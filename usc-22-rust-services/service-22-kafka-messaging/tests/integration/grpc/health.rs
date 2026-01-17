//! Integration tests for Health gRPC endpoints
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
use tonic::Request;
use tonic_health::pb::{health_client::HealthClient, HealthCheckRequest};

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_health_check_integration() {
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

    // Create channel and client
    let channel = tonic::transport::Channel::from_shared(format!("http://{}", addr))
        .expect("Invalid URI")
        .connect()
        .await
        .expect("Failed to connect to gRPC server");
    let mut client = HealthClient::new(channel);

    // Health check request (empty service = overall health)
    let request = Request::new(HealthCheckRequest {
        service: "".to_string(),
    });

    // NOTE: Health endpoint is PUBLIC - no auth token needed

    // Call Check
    let response = client
        .check(request)
        .await
        .unwrap_or_else(|status| panic!("Health Check gRPC error: {:?}", status));
    let inner = response.get_ref();

    // Response should have SERVING status (1)
    // tonic_health returns: 0=UNKNOWN, 1=SERVING, 2=NOT_SERVING, 3=SERVICE_UNKNOWN
    assert_eq!(inner.status, 1, "Health Check should return SERVING status");
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_health_check_specific_service() {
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

    // Create channel and client
    let channel = tonic::transport::Channel::from_shared(format!("http://{}", addr))
        .expect("Invalid URI")
        .connect()
        .await
        .expect("Failed to connect to gRPC server");
    let mut client = HealthClient::new(channel);

    // Health check request for specific service (use actual registered service name)
    // The server registers services like "usc.kafka.v1.TopicManagementService"
    let request = Request::new(HealthCheckRequest {
        service: "usc.kafka.v1.TopicManagementService".to_string(),
    });

    // NOTE: Health endpoint is PUBLIC - no auth token needed

    // Call Check
    let response = client.check(request).await;

    // Should succeed - print error if it fails
    if let Err(ref e) = response {
        eprintln!("Health check failed with error: {:?}", e);
    }
    assert!(response.is_ok(), "Health Check should succeed");
    let response = response.unwrap();
    let inner = response.get_ref();

    // Response should have SERVING status (1)
    assert_eq!(inner.status, 1, "Health Check should return SERVING status");
}
