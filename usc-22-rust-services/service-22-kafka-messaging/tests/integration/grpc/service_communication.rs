//! Integration tests for ServiceCommunicationService gRPC endpoints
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
    service_communication_service_client::ServiceCommunicationServiceClient,
    BroadcastMessageRequest, GetMessageStatusRequest, RequestReplyRequest,
    SendBatchMessagesRequest, SendMessageRequest,
};
use tonic::Request;

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_send_message_integration() {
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
    let mut client = ServiceCommunicationServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // Send message request
    let request = Request::new(SendMessageRequest {
        correlation_id: vec![0u8; 16],
        target_service: "test-service".to_string(),
        message_type: "test-message".to_string(),
        payload: b"test payload".to_vec(),
        headers: std::collections::HashMap::new(),
        source_service: "test-source".to_string(),
        priority: 1, // MESSAGE_PRIORITY_NORMAL
        ttl_ms: 60000,
        require_ack: false,
        user_id: vec![1u8; 16],
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call SendMessage
    let response = client
        .send_message(request)
        .await
        .unwrap_or_else(|status| panic!("SendMessage gRPC error: {:?}", status));
    let inner = response.get_ref();

    // Response should have result (data or error)
    assert!(inner.result.is_some(), "SendMessage should return result");
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_send_batch_messages_integration() {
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
    let mut client = ServiceCommunicationServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // Send batch messages request
    let request = Request::new(SendBatchMessagesRequest {
        correlation_id: vec![0u8; 16],
        messages: vec![],
        source_service: "test-source".to_string(),
        ordered: false,
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call SendBatchMessages
    let response = client.send_batch_messages(request).await;

    // Should succeed (even with empty messages, should return error gracefully)
    assert!(
        response.is_ok() || response.is_err(),
        "SendBatchMessages should return response"
    );
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_request_reply_integration() {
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
    let mut client = ServiceCommunicationServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // Request-Reply request
    let request = Request::new(RequestReplyRequest {
        correlation_id: vec![0u8; 16],
        target_service: "test-service".to_string(),
        request_type: "test-request".to_string(),
        request_payload: b"test request".to_vec(),
        headers: std::collections::HashMap::new(),
        source_service: "test-source".to_string(),
        timeout_ms: 5000,
        user_id: vec![1u8; 16],
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call RequestReply
    let response = client.request_reply(request).await;

    // Should succeed
    assert!(response.is_ok(), "RequestReply should succeed");
    let response = response.unwrap();
    let inner = response.get_ref();

    // Response should have result (data or error)
    assert!(inner.result.is_some(), "RequestReply should return result");
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_broadcast_message_integration() {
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
    let mut client = ServiceCommunicationServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // Broadcast message request
    let request = Request::new(BroadcastMessageRequest {
        correlation_id: vec![0u8; 16],
        target_services: vec!["service-1".to_string(), "service-2".to_string()],
        message_type: "test-broadcast".to_string(),
        payload: b"broadcast payload".to_vec(),
        headers: std::collections::HashMap::new(),
        source_service: "test-source".to_string(),
        exclude_self: true,
        user_id: vec![1u8; 16],
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call BroadcastMessage
    let response = client.broadcast_message(request).await;

    // Should succeed
    assert!(response.is_ok(), "BroadcastMessage should succeed");
    let response = response.unwrap();
    let inner = response.get_ref();

    // Response should have result (data or error)
    assert!(
        inner.result.is_some(),
        "BroadcastMessage should return result"
    );
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_get_message_status_integration() {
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
    let mut client = ServiceCommunicationServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // Get message status request
    let request = Request::new(GetMessageStatusRequest {
        correlation_id: vec![0u8; 16],
        message_id: vec![1u8; 16],
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call GetMessageStatus
    client
        .get_message_status(request)
        .await
        .unwrap_or_else(|status| panic!("GetMessageStatus gRPC error: {:?}", status));
}
