//! Integration tests for StreamProcessingService gRPC endpoints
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
    stream_processing_service_client::StreamProcessingServiceClient, CreateStreamProcessorRequest,
    DeleteStreamProcessorRequest, GetStreamProcessorStatusRequest,
};
use std::collections::HashMap;
use tonic::Request;

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_create_stream_processor_integration() {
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
    let mut client = StreamProcessingServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // Create stream processor request
    let processor_name = format!("test-processor-{}", uuid::Uuid::now_v7());
    let mut parameters = HashMap::new();
    parameters.insert("window.size".to_string(), "60".to_string());

    let request = Request::new(CreateStreamProcessorRequest {
        correlation_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        processor_name: processor_name.clone(),
        description: "Integration test processor".to_string(), // String (not Option)
        input_topic: format!("input-topic-{}", uuid::Uuid::now_v7()),
        output_topic: format!("output-topic-{}", uuid::Uuid::now_v7()),
        processor_type: 1,                         // i32 (enum ProcessorType)
        processor_config: "{}".to_string(),        // String (not Option)
        owner_service: "test-service".to_string(), // String (not Option)
        parameters: parameters.clone(),
        parallelism: 4,                         // i32
        state_store: "state-store".to_string(), // String (not Option)
        dependencies: vec![],
        processor_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        user_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call CreateStreamProcessor
    let response = client.create_stream_processor(request).await;

    // Assert success
    assert!(response.is_ok(), "CreateStreamProcessor should succeed");
    let response = response.unwrap();
    let inner = response.get_ref();

    // Response should have result
    assert!(
        inner.result.is_some(),
        "CreateStreamProcessor should return result"
    );
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_get_stream_processor_status_integration() {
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
    let mut client = StreamProcessingServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // First create a processor
    let processor_name = format!("test-processor-status-{}", uuid::Uuid::now_v7());
    let processor_id = uuid::Uuid::now_v7().into_bytes().to_vec();
    let create_request = Request::new(CreateStreamProcessorRequest {
        correlation_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        processor_name: processor_name.clone(),
        description: String::new(), // String (not Option)
        input_topic: format!("input-{}", uuid::Uuid::now_v7()),
        output_topic: format!("output-{}", uuid::Uuid::now_v7()),
        processor_type: 1,               // i32 (enum ProcessorType)
        processor_config: String::new(), // String (not Option)
        owner_service: String::new(),    // String (not Option)
        parameters: HashMap::new(),
        parallelism: 1,
        state_store: String::new(), // String (not Option)
        dependencies: vec![],
        processor_id: processor_id.clone(),
        user_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
    });

    // Add opaque token for authentication
    let create_request = helpers::add_opaque_token_to_request(create_request).await;

    let _create_response = client.create_stream_processor(create_request).await;

    // Get stream processor status request
    let request = Request::new(GetStreamProcessorStatusRequest {
        correlation_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        processor_id: processor_id.clone(),
        include_metrics: true,
        include_logs: true,
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call GetStreamProcessorStatus
    let response = client.get_stream_processor_status(request).await;

    // Assert success
    assert!(
        response.is_ok(),
        "GetStreamProcessorStatus should return response"
    );
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_delete_stream_processor_integration() {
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
    let mut client = StreamProcessingServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // First create a processor
    let processor_name = format!("test-processor-delete-{}", uuid::Uuid::now_v7());
    let processor_id = uuid::Uuid::now_v7().into_bytes().to_vec();
    let create_request = Request::new(CreateStreamProcessorRequest {
        correlation_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        processor_name: processor_name.clone(),
        description: String::new(), // String (not Option)
        input_topic: format!("input-{}", uuid::Uuid::now_v7()),
        output_topic: format!("output-{}", uuid::Uuid::now_v7()),
        processor_type: 1,               // i32 (enum ProcessorType)
        processor_config: String::new(), // String (not Option)
        owner_service: String::new(),    // String (not Option)
        parameters: HashMap::new(),
        parallelism: 1,
        state_store: String::new(), // String (not Option)
        dependencies: vec![],
        processor_id: processor_id.clone(),
        user_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
    });

    // Add opaque token for authentication
    let create_request = helpers::add_opaque_token_to_request(create_request).await;

    let _create_response = client.create_stream_processor(create_request).await;

    // Delete stream processor request
    let request = Request::new(DeleteStreamProcessorRequest {
        correlation_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        processor_id: processor_id.clone(),
        force: false,
        reason: Some("Integration test deletion".to_string()), // Option<String>
        user_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call DeleteStreamProcessor
    let response = client.delete_stream_processor(request).await;

    // Assert success
    assert!(response.is_ok(), "DeleteStreamProcessor should succeed");
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_create_stream_processor_validation_error() {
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
    let mut client = StreamProcessingServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // Create stream processor request with invalid data (empty processor_name)
    let request = Request::new(CreateStreamProcessorRequest {
        correlation_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        processor_name: String::new(), // Invalid: empty processor_name
        description: String::new(),
        input_topic: "input-topic".to_string(),
        output_topic: "output-topic".to_string(),
        processor_type: 1, // i32 (enum ProcessorType)
        processor_config: String::new(),
        owner_service: String::new(),
        parameters: HashMap::new(),
        parallelism: 1,
        state_store: String::new(),
        dependencies: vec![],
        processor_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        user_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call CreateStreamProcessor - should fail validation
    let response = client.create_stream_processor(request).await;

    // Should return error (validation failure)
    assert!(
        response.is_err(),
        "CreateStreamProcessor with invalid data should fail"
    );
}
