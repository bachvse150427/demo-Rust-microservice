//! Integration tests for TopicManagementService gRPC endpoints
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
    topic_management_service_client::TopicManagementServiceClient, CreateTopicRequest,
    DeleteTopicRequest, GetTopicInfoRequest, ListTopicsRequest, UpdateTopicConfigRequest,
};
use std::collections::HashMap;
use tonic::Request;

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_create_topic_integration() {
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
    let mut client = TopicManagementServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // Create topic request with unique name
    let topic_name = format!("test-topic-{}", uuid::Uuid::now_v7());
    let mut configs = HashMap::new();
    configs.insert("retention.ms".to_string(), "86400000".to_string());

    let request = Request::new(CreateTopicRequest {
        topic_name: topic_name.clone(),
        partitions: 3,
        replication_factor: 1,
        configs: configs.clone(),
        description: Some("Integration test topic".to_string()),
        owner_service: Some("test-service".to_string()),
        enable_compression: true,
        retention_ms: 86400000,
        cleanup_policy: 1, // CLEANUP_POLICY_DELETE
        topic_id: vec![],  // Empty for now
        user_id: vec![],   // Empty for now
        correlation_id: vec![],
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call CreateTopic
    let response = client.create_topic(request).await;

    // Assert success
    assert!(response.is_ok(), "CreateTopic should succeed");
    let response = response.unwrap();
    let inner = response.get_ref();

    // Response should have result (data or error)
    assert!(inner.result.is_some(), "CreateTopic should return result");
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_list_topics_integration() {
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
    let mut client = TopicManagementServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // List topics request
    let request = Request::new(ListTopicsRequest {
        pattern: Some("test-*".to_string()),
        include_internal: false,
        owner_service: None,
        page_size: 50,
        page_token: String::new(),
        correlation_id: vec![],
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call ListTopics
    let response = client.list_topics(request).await;

    // Assert success
    assert!(response.is_ok(), "ListTopics should succeed");
    let response = response.unwrap();
    let inner = response.get_ref();

    // Response should have result
    assert!(inner.result.is_some(), "ListTopics should return result");
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_get_topic_info_integration() {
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
    let mut client = TopicManagementServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // First create a topic
    let topic_name = format!("test-topic-info-{}", uuid::Uuid::now_v7());
    let create_request = Request::new(CreateTopicRequest {
        topic_name: topic_name.clone(),
        partitions: 3,
        replication_factor: 1,
        configs: HashMap::new(),
        description: None,
        owner_service: None,
        enable_compression: false,
        retention_ms: 0,
        cleanup_policy: 1, // CLEANUP_POLICY_DELETE
        topic_id: vec![],
        user_id: vec![],
        correlation_id: vec![],
    });

    // Add opaque token for authentication
    let create_request = helpers::add_opaque_token_to_request(create_request).await;

    let create_response = client.create_topic(create_request).await;
    assert!(create_response.is_ok(), "Should create topic first");

    // Get topic info request
    let request = Request::new(GetTopicInfoRequest {
        topic_name: topic_name.clone(),
        include_configs: true,
        include_metrics: true,
        correlation_id: vec![],
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call GetTopicInfo
    let response = client.get_topic_info(request).await;

    // Assert success
    assert!(response.is_ok(), "GetTopicInfo should succeed");
    let response = response.unwrap();
    let inner = response.get_ref();

    // Response should have result
    assert!(inner.result.is_some(), "GetTopicInfo should return result");
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_update_topic_config_integration() {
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
    let mut client = TopicManagementServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // First create a topic
    let topic_name = format!("test-topic-update-{}", uuid::Uuid::now_v7());
    let create_request = Request::new(CreateTopicRequest {
        topic_name: topic_name.clone(),
        partitions: 3,
        replication_factor: 1,
        configs: HashMap::new(),
        description: None,
        owner_service: None,
        enable_compression: false,
        retention_ms: 0,
        cleanup_policy: 1,
        topic_id: vec![],
        user_id: vec![],
        correlation_id: vec![],
    });

    // Add opaque token for authentication
    let create_request = helpers::add_opaque_token_to_request(create_request).await;

    let create_response = client.create_topic(create_request).await;
    assert!(create_response.is_ok(), "Should create topic first");

    // Update topic config
    let mut configs = HashMap::new();
    configs.insert("retention.ms".to_string(), "172800000".to_string());

    let request = Request::new(UpdateTopicConfigRequest {
        topic_name: topic_name.clone(),
        configs: configs.clone(),
        reason: Some("Integration test update".to_string()),
        user_id: vec![],
        correlation_id: vec![],
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call UpdateTopicConfig
    let response = client.update_topic_config(request).await;

    // Assert success
    assert!(response.is_ok(), "UpdateTopicConfig should succeed");
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_delete_topic_integration() {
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
    let mut client = TopicManagementServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // First create a topic
    let topic_name = format!("test-topic-delete-{}", uuid::Uuid::now_v7());
    let create_request = Request::new(CreateTopicRequest {
        topic_name: topic_name.clone(),
        partitions: 3,
        replication_factor: 1,
        configs: HashMap::new(),
        description: None,
        owner_service: None,
        enable_compression: false,
        retention_ms: 0,
        cleanup_policy: 1,
        topic_id: vec![],
        user_id: vec![],
        correlation_id: vec![],
    });

    // Add opaque token for authentication
    let create_request = helpers::add_opaque_token_to_request(create_request).await;

    let create_response = client.create_topic(create_request).await;
    assert!(create_response.is_ok(), "Should create topic first");

    // Delete topic request
    let request = Request::new(DeleteTopicRequest {
        topic_name: topic_name.clone(),
        force: false,
        reason: Some("Integration test deletion".to_string()),
        user_id: vec![],
        correlation_id: vec![],
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call DeleteTopic
    let response = client.delete_topic(request).await;

    // Assert success
    assert!(response.is_ok(), "DeleteTopic should succeed");
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_create_topic_validation_error() {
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
    let mut client = TopicManagementServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // Create topic request with invalid data (empty topic_name)
    let request = Request::new(CreateTopicRequest {
        topic_name: "".to_string(), // Invalid: empty topic name
        partitions: 3,
        replication_factor: 1,
        configs: HashMap::new(),
        description: None,
        owner_service: None,
        enable_compression: false,
        retention_ms: 0,
        cleanup_policy: 1,
        topic_id: vec![],
        user_id: vec![],
        correlation_id: vec![],
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call CreateTopic - should fail validation
    let response = client.create_topic(request).await;

    // Should return error (validation failure)
    assert!(
        response.is_err(),
        "CreateTopic with invalid data should fail"
    );
}
