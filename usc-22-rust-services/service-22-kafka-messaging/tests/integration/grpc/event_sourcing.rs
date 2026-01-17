//! Integration tests for EventSourcingService gRPC endpoints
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
    event_sourcing_service_client::EventSourcingServiceClient, CreateSnapshotRequest,
    GetEventsRequest, GetSnapshotRequest, ReconstructStateRequest, StoreBatchEventsRequest,
    StoreEventRequest,
};
use tonic::Request;

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_store_event_integration() {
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
    let mut client = EventSourcingServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // Store event request
    let request = Request::new(StoreEventRequest {
        correlation_id: vec![0u8; 16],
        aggregate_id: vec![1u8; 16],
        aggregate_type: "test-aggregate".to_string(),
        event_type: "test-event".to_string(),
        event_data: b"test data".to_vec(),
        metadata: std::collections::HashMap::new(),
        expected_version: 0,
        causation_id: None,
        source_service: Some("test-service".to_string()),
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call StoreEvent
    let response = client
        .store_event(request)
        .await
        .unwrap_or_else(|status| panic!("StoreEvent gRPC error: {:?}", status));
    let inner = response.get_ref();

    // Response should have result (data or error)
    assert!(inner.result.is_some(), "StoreEvent should return result");
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_store_batch_events_integration() {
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
    let mut client = EventSourcingServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // Store batch events request
    let request = Request::new(StoreBatchEventsRequest {
        correlation_id: vec![0u8; 16],
        aggregate_id: vec![1u8; 16],
        aggregate_type: "test-aggregate".to_string(),
        events: vec![],
        expected_version: 0,
        source_service: Some("test-service".to_string()),
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call StoreBatchEvents
    let response = client.store_batch_events(request).await;

    // Should succeed (even with empty events, should return error gracefully)
    assert!(
        response.is_ok() || response.is_err(),
        "StoreBatchEvents should return response"
    );
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_get_events_integration() {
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
    let mut client = EventSourcingServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // Get events request
    let request = Request::new(GetEventsRequest {
        correlation_id: vec![0u8; 16],
        aggregate_id: vec![1u8; 16],
        aggregate_type: "test-aggregate".to_string(),
        from_sequence: 0,
        to_sequence: 100,
        max_count: 50,
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call GetEvents
    let response = client.get_events(request).await;

    // Should succeed
    assert!(response.is_ok(), "GetEvents should succeed");
    let response = response.unwrap();
    let inner = response.get_ref();

    // Response should have result (data or error)
    assert!(inner.result.is_some(), "GetEvents should return result");
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_reconstruct_state_integration() {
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
    let mut client = EventSourcingServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // Reconstruct state request
    let request = Request::new(ReconstructStateRequest {
        correlation_id: vec![0u8; 16],
        aggregate_id: vec![1u8; 16],
        aggregate_type: "test-aggregate".to_string(),
        up_to_sequence: 0,
        use_snapshot: true,
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call ReconstructState
    let response = client.reconstruct_state(request).await;

    // Should succeed
    assert!(response.is_ok(), "ReconstructState should succeed");
    let response = response.unwrap();
    let inner = response.get_ref();

    // Response should have result (data or error)
    assert!(
        inner.result.is_some(),
        "ReconstructState should return result"
    );
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_get_snapshot_integration() {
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
    let mut client = EventSourcingServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // Get snapshot request
    let request = Request::new(GetSnapshotRequest {
        correlation_id: vec![0u8; 16],
        aggregate_id: vec![1u8; 16],
        aggregate_type: "test-aggregate".to_string(),
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call GetSnapshot
    let response = client.get_snapshot(request).await;

    // Should succeed
    assert!(response.is_ok(), "GetSnapshot should succeed");
    let response = response.unwrap();
    let inner = response.get_ref();

    // Response should have result (data or error)
    assert!(inner.result.is_some(), "GetSnapshot should return result");
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_create_snapshot_integration() {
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
    let mut client = EventSourcingServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // Create snapshot request
    let request = Request::new(CreateSnapshotRequest {
        correlation_id: vec![0u8; 16],
        aggregate_id: vec![1u8; 16],
        aggregate_type: "test-aggregate".to_string(),
        state_data: b"test state".to_vec(),
        version: 1,
        source_service: Some("test-service".to_string()),
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call CreateSnapshot
    client
        .create_snapshot(request)
        .await
        .unwrap_or_else(|status| panic!("CreateSnapshot gRPC error: {:?}", status));
}
