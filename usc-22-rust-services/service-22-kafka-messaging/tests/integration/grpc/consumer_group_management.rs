//! Integration tests for ConsumerGroupManagementService gRPC endpoints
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
    consumer_group_management_service_client::ConsumerGroupManagementServiceClient,
    CreateConsumerGroupRequest, DeleteConsumerGroupRequest, GetConsumerGroupInfoRequest,
    ResetConsumerGroupOffsetRequest,
};
use std::collections::HashMap;
use tonic::Request;

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_create_consumer_group_integration() {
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
    let mut client = ConsumerGroupManagementServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // Create consumer group request
    let group_id = uuid::Uuid::now_v7().into_bytes().to_vec();
    let mut configs = HashMap::new();
    configs.insert("session.timeout.ms".to_string(), "30000".to_string());

    let request = Request::new(CreateConsumerGroupRequest {
        correlation_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        group_id: group_id.clone(),
        description: Some("Integration test group".to_string()), // Option<String>
        owner_service: Some("test-service".to_string()),         // Option<String>
        topics: vec!["test-topic".to_string()],
        configs: configs.clone(),
        coordinator: Some("broker-1".to_string()), // Option<String>
        max_members: 10,                           // i32
        protocol_type: "consumer".to_string(),
        user_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call CreateConsumerGroup
    let response = client.create_consumer_group(request).await;

    // Assert success
    assert!(response.is_ok(), "CreateConsumerGroup should succeed");
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_get_consumer_group_info_integration() {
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
    let mut client = ConsumerGroupManagementServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // First create a consumer group
    let group_id = uuid::Uuid::now_v7().into_bytes().to_vec();
    let create_request = Request::new(CreateConsumerGroupRequest {
        correlation_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        group_id: group_id.clone(),
        description: None,   // Option<String>
        owner_service: None, // Option<String>
        topics: vec![],
        configs: HashMap::new(),
        coordinator: None, // Option<String>
        max_members: 0,    // i32
        protocol_type: String::new(),
        user_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
    });

    // Add opaque token for authentication
    let create_request = helpers::add_opaque_token_to_request(create_request).await;

    let _create_response = client.create_consumer_group(create_request).await;

    // Get consumer group info request
    let request = Request::new(GetConsumerGroupInfoRequest {
        correlation_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        group_id: group_id.clone(),
        include_members: true,
        include_offsets: true,
        include_metrics: true,
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call GetConsumerGroupInfo
    let response = client.get_consumer_group_info(request).await;

    // Assert success
    assert!(
        response.is_ok(),
        "GetConsumerGroupInfo should return response"
    );
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_reset_consumer_group_offset_integration() {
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
    let mut client = ConsumerGroupManagementServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // First create a consumer group
    let group_id = uuid::Uuid::now_v7().into_bytes().to_vec();
    let create_request = Request::new(CreateConsumerGroupRequest {
        correlation_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        group_id: group_id.clone(),
        description: None,   // Option<String>
        owner_service: None, // Option<String>
        topics: vec![],
        configs: HashMap::new(),
        coordinator: None, // Option<String>
        max_members: 0,    // i32
        protocol_type: String::new(),
        user_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
    });

    // Add opaque token for authentication
    let create_request = helpers::add_opaque_token_to_request(create_request).await;

    let _create_response = client.create_consumer_group(create_request).await;

    // Reset consumer group offset request
    let request = Request::new(ResetConsumerGroupOffsetRequest {
        correlation_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        group_id: group_id.clone(),
        topic: "test-topic".to_string(),
        partition: 0, // i32
        offset: 100,  // i64
        strategy: 0,  // i32 (enum OffsetResetStrategy)
        timestamp: None,
        reason: Some("Integration test reset".to_string()), // Option<String>
        user_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call ResetConsumerGroupOffset
    let response = client.reset_consumer_group_offset(request).await;

    // Assert success
    assert!(
        response.is_ok(),
        "ResetConsumerGroupOffset should return response"
    );
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_delete_consumer_group_integration() {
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
    let mut client = ConsumerGroupManagementServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // First create a consumer group
    let group_id = uuid::Uuid::now_v7().into_bytes().to_vec();
    let create_request = Request::new(CreateConsumerGroupRequest {
        correlation_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        group_id: group_id.clone(),
        description: None,   // Option<String>
        owner_service: None, // Option<String>
        topics: vec![],
        configs: HashMap::new(),
        coordinator: None, // Option<String>
        max_members: 0,    // i32
        protocol_type: String::new(),
        user_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
    });

    // Add opaque token for authentication
    let create_request = helpers::add_opaque_token_to_request(create_request).await;

    let _create_response = client.create_consumer_group(create_request).await;

    // Delete consumer group request
    let request = Request::new(DeleteConsumerGroupRequest {
        correlation_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        group_id: group_id.clone(),
        force: false,
        reason: Some("Integration test deletion".to_string()), // Option<String>
        user_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call DeleteConsumerGroup
    let response = client.delete_consumer_group(request).await;

    // Assert success
    assert!(response.is_ok(), "DeleteConsumerGroup should succeed");
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_create_consumer_group_validation_error() {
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
    let mut client = ConsumerGroupManagementServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // Create consumer group request with invalid data (empty group_id)
    let request = Request::new(CreateConsumerGroupRequest {
        correlation_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        group_id: vec![], // Invalid: empty group_id
        description: None,
        owner_service: None,
        topics: vec![],
        configs: HashMap::new(),
        coordinator: None,
        max_members: 0,
        protocol_type: String::new(),
        user_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call CreateConsumerGroup - should fail validation
    let response = client.create_consumer_group(request).await;

    // Should return error (validation failure)
    assert!(
        response.is_err(),
        "CreateConsumerGroup with invalid data should fail"
    );
}
