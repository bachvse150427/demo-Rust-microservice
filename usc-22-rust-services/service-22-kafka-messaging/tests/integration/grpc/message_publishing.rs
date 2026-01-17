//! Integration tests for MessagePublishingService gRPC endpoints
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
    message_publishing_service_client::MessagePublishingServiceClient, BatchMessage,
    PublishBatchRequest, PublishJsonMessageRequest, PublishMessageRequest,
};
use std::collections::HashMap;
use tonic::Request;

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_publish_message_integration() {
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
    let mut client = MessagePublishingServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // Publish message request
    let topic_name = format!("test-topic-pub-{}", uuid::Uuid::now_v7());
    let mut headers = HashMap::new();
    headers.insert("correlation-id".to_string(), "test-123".to_string());

    let request = Request::new(PublishMessageRequest {
        correlation_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        topic: topic_name.clone(),
        key: Some("test-key".to_string()), // Option<String>
        value: b"test message value".to_vec(),
        headers: headers.clone(),
        partition: Some(-1), // Option<i32>, -1 means auto-assign
        timestamp: Some(prost_types::Timestamp {
            seconds: chrono::Utc::now().timestamp(),
            nanos: 0,
        }),
        source_service: Some("test-service".to_string()), // Option<String>
        user_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call PublishMessage
    let response = client.publish_message(request).await;

    // Assert success
    assert!(response.is_ok(), "PublishMessage should succeed");
    let response = response.unwrap();
    let inner = response.get_ref();

    // Response should have result
    assert!(
        inner.result.is_some(),
        "PublishMessage should return result"
    );
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_publish_message_with_partition() {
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
    let mut client = MessagePublishingServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    let topic_name = format!("test-topic-partition-{}", uuid::Uuid::now_v7());

    // Publish message to specific partition
    let request = Request::new(PublishMessageRequest {
        correlation_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        topic: topic_name.clone(),
        key: Some("partition-key".to_string()), // Option<String>
        value: b"message for partition 0".to_vec(),
        headers: HashMap::new(),
        partition: Some(0), // Option<i32>, specific partition
        timestamp: None,
        source_service: None, // Option<String>
        user_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call PublishMessage
    let response = client.publish_message(request).await;

    // Assert success
    assert!(
        response.is_ok(),
        "PublishMessage to partition should succeed"
    );
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_publish_json_message_integration() {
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
    let mut client = MessagePublishingServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // Publish JSON message request
    let topic_name = format!("test-topic-json-{}", uuid::Uuid::now_v7());
    let json_value = serde_json::json!({
        "id": "123",
        "message": "test message",
        "timestamp": chrono::Utc::now().to_rfc3339()
    });

    let request = Request::new(PublishJsonMessageRequest {
        correlation_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        topic: topic_name.clone(),
        key: Some("json-key".to_string()), // Option<String>
        json_data: json_value.to_string(),
        headers: HashMap::new(),
        partition: Some(-1), // Option<i32>
        timestamp: None,
        source_service: None, // Option<String>
        user_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call PublishJsonMessage
    let response = client.publish_json_message(request).await;

    // Assert success
    assert!(response.is_ok(), "PublishJsonMessage should succeed");
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_publish_batch_integration() {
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
    let mut client = MessagePublishingServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // Publish batch request
    let topic_name = format!("test-topic-batch-{}", uuid::Uuid::now_v7());
    let messages = vec![
        BatchMessage {
            key: Some("key1".to_string()), // Option<String>
            value: b"value1".to_vec(),
            headers: HashMap::new(),
            partition: Some(-1), // Option<i32>, -1 means auto-assign
            timestamp: None,
            correlation_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        },
        BatchMessage {
            key: Some("key2".to_string()), // Option<String>
            value: b"value2".to_vec(),
            headers: HashMap::new(),
            partition: Some(-1), // Option<i32>
            timestamp: None,
            correlation_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        },
        BatchMessage {
            key: Some("key3".to_string()), // Option<String>
            value: b"value3".to_vec(),
            headers: HashMap::new(),
            partition: Some(0), // Option<i32>, specific partition
            timestamp: None,
            correlation_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        },
    ];

    let request = Request::new(PublishBatchRequest {
        correlation_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        topic: topic_name.clone(),
        messages: messages.clone(),
        ordered: true,
        batch_size: 3,                                    // i32
        source_service: Some("test-service".to_string()), // Option<String>
        user_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call PublishBatch
    let response = client.publish_batch(request).await;

    // Assert success
    assert!(response.is_ok(), "PublishBatch should succeed");
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_publish_message_validation_error() {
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
    let mut client = MessagePublishingServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // Publish message request with invalid data (empty topic)
    let request = Request::new(PublishMessageRequest {
        correlation_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        topic: String::new(),              // Invalid: empty topic
        key: Some("test-key".to_string()), // Option<String>
        value: b"test value".to_vec(),
        headers: HashMap::new(),
        partition: Some(-1), // Option<i32>
        timestamp: None,
        source_service: None, // Option<String>
        user_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call PublishMessage - should fail validation
    let response = client.publish_message(request).await;

    // Should return error (validation failure)
    assert!(
        response.is_err(),
        "PublishMessage with invalid data should fail"
    );
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_publish_batch_empty_messages() {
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
    let mut client = MessagePublishingServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // Publish batch request with empty messages
    let request = Request::new(PublishBatchRequest {
        correlation_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        topic: format!("test-topic-empty-{}", uuid::Uuid::now_v7()),
        messages: vec![], // Invalid: empty messages
        ordered: false,
        batch_size: 0,
        source_service: None, // Option<String>
        user_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call PublishBatch - should fail validation
    let response = client.publish_batch(request).await;

    // Should return error (validation failure)
    assert!(
        response.is_err(),
        "PublishBatch with empty messages should fail"
    );
}
