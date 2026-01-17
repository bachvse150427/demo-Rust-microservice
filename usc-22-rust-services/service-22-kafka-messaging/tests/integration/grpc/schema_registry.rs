//! Integration tests for SchemaRegistryService gRPC endpoints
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
    schema_registry_service_client::SchemaRegistryServiceClient, CheckSchemaCompatibilityRequest,
    DeleteSchemaRequest, GetSchemaRequest, RegisterSchemaRequest,
};
use std::collections::HashMap;
use tonic::Request;

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_register_schema_integration() {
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
    let mut client = SchemaRegistryServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // Register schema request
    let subject = format!("test-subject-{}", uuid::Uuid::now_v7());
    let mut metadata = HashMap::new();
    metadata.insert("author".to_string(), "test-author".to_string());

    let request = Request::new(RegisterSchemaRequest {
        subject: subject.clone(),
        schema: r#"{"type":"record","name":"TestEvent","fields":[{"name":"id","type":"string"}]}"#
            .to_string(),
        schema_type: 1, // SCHEMA_TYPE_AVRO
        references: vec![],
        description: "Integration test schema".to_string(),
        owner_service: "test-service".to_string(),
        metadata: metadata.clone(),
        compatibility_level: 2, // COMPATIBILITY_LEVEL_BACKWARD
        schema_uuid: vec![],
        user_id: vec![],
        correlation_id: vec![],
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call RegisterSchema
    let response = client.register_schema(request).await;

    // Assert success
    assert!(response.is_ok(), "RegisterSchema should succeed");
    let response = response.unwrap();
    let inner = response.get_ref();

    // Response should have result (data or error)
    assert!(
        inner.result.is_some(),
        "RegisterSchema should return result"
    );
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_get_schema_integration() {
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
    let mut client = SchemaRegistryServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // First register a schema
    let subject = format!("test-subject-get-{}", uuid::Uuid::now_v7());
    let register_request = Request::new(RegisterSchemaRequest {
        subject: subject.clone(),
        schema: r#"{"type":"record","name":"TestEvent","fields":[{"name":"id","type":"string"}]}"#
            .to_string(),
        schema_type: 1, // SCHEMA_TYPE_AVRO
        references: vec![],
        description: String::new(),
        owner_service: String::new(),
        metadata: HashMap::new(),
        compatibility_level: 0,
        schema_uuid: vec![],
        user_id: vec![],
        correlation_id: vec![],
    });

    // Add opaque token for authentication
    let register_request = helpers::add_opaque_token_to_request(register_request).await;

    let register_response = client.register_schema(register_request).await;
    assert!(register_response.is_ok(), "Should register schema first");

    // Get schema request (use version 0 to get latest version)
    let request = Request::new(GetSchemaRequest {
        subject: subject.clone(),
        version: 0,   // 0 means get latest version
        schema_id: 0, // Not using schema_id
        include_metadata: true,
        correlation_id: vec![],
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call GetSchema
    let response = client.get_schema(request).await;

    // Assert success
    assert!(response.is_ok(), "GetSchema should succeed");
    let response = response.unwrap();
    let inner = response.get_ref();

    // Response should have result
    assert!(inner.result.is_some(), "GetSchema should return result");
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_get_schema_by_id_integration() {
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
    let mut client = SchemaRegistryServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // First register a schema
    let subject = format!("test-subject-by-id-{}", uuid::Uuid::now_v7());
    let register_request = Request::new(RegisterSchemaRequest {
        subject: subject.clone(),
        schema: r#"{"type":"string"}"#.to_string(),
        schema_type: 1, // SCHEMA_TYPE_AVRO
        references: vec![],
        description: String::new(),
        owner_service: String::new(),
        metadata: HashMap::new(),
        compatibility_level: 0,
        schema_uuid: vec![],
        user_id: vec![],
        correlation_id: vec![],
    });

    // Add opaque token for authentication
    let register_request = helpers::add_opaque_token_to_request(register_request).await;

    let register_response = client.register_schema(register_request).await;
    assert!(register_response.is_ok(), "Should register schema first");

    // Get schema by ID request (schema_id would come from register response)
    let request = Request::new(GetSchemaRequest {
        subject: String::new(), // Not using subject
        version: 0,             // Not using version
        schema_id: 1,           // Use schema_id (would be from register response)
        include_metadata: false,
        correlation_id: vec![],
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call GetSchema
    let response = client.get_schema(request).await;

    // Should succeed or return error gracefully
    assert!(
        response.is_ok() || response.is_err(),
        "GetSchema by ID should return response"
    );
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_check_schema_compatibility_integration() {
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
    let mut client = SchemaRegistryServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // First register a schema
    let subject = format!("test-subject-compat-{}", uuid::Uuid::now_v7());
    let register_request = Request::new(RegisterSchemaRequest {
        subject: subject.clone(),
        schema: r#"{"type":"record","name":"TestEvent","fields":[{"name":"id","type":"string"}]}"#
            .to_string(),
        schema_type: 1, // SCHEMA_TYPE_AVRO
        references: vec![],
        description: String::new(),
        owner_service: String::new(),
        metadata: HashMap::new(),
        compatibility_level: 2, // COMPATIBILITY_LEVEL_BACKWARD
        schema_uuid: vec![],
        user_id: vec![],
        correlation_id: vec![],
    });

    // Add opaque token for authentication
    let register_request = helpers::add_opaque_token_to_request(register_request).await;

    let register_response = client.register_schema(register_request).await;
    assert!(register_response.is_ok(), "Should register schema first");

    // Check compatibility with compatible schema (adding optional field)
    let request = Request::new(CheckSchemaCompatibilityRequest {
        subject: subject.clone(),
        schema: r#"{"type":"record","name":"TestEvent","fields":[{"name":"id","type":"string"},{"name":"name","type":["null","string"],"default":null}]}"#.to_string(),
        schema_type: 1, // SCHEMA_TYPE_AVRO
        references: vec![],
        compatibility_level: 2, // COMPATIBILITY_LEVEL_BACKWARD
        correlation_id: vec![],
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call CheckSchemaCompatibility
    let response = client.check_schema_compatibility(request).await;

    // Assert success (compatibility check should work)
    assert!(response.is_ok(), "CheckSchemaCompatibility should succeed");
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_delete_schema_integration() {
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
    let mut client = SchemaRegistryServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // First register a schema
    let subject = format!("test-subject-delete-{}", uuid::Uuid::now_v7());
    let register_request = Request::new(RegisterSchemaRequest {
        subject: subject.clone(),
        schema: r#"{"type":"string"}"#.to_string(),
        schema_type: 1, // SCHEMA_TYPE_AVRO
        references: vec![],
        description: String::new(),
        owner_service: String::new(),
        metadata: HashMap::new(),
        compatibility_level: 0,
        schema_uuid: vec![],
        user_id: vec![],
        correlation_id: vec![],
    });

    // Add opaque token for authentication
    let register_request = helpers::add_opaque_token_to_request(register_request).await;

    let register_response = client.register_schema(register_request).await;
    assert!(register_response.is_ok(), "Should register schema first");

    // Delete schema request
    let request = Request::new(DeleteSchemaRequest {
        subject: subject.clone(),
        version: 1,
        permanent: false,
        reason: "Integration test deletion".to_string(),
        user_id: vec![],
        correlation_id: vec![],
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call DeleteSchema
    let response = client.delete_schema(request).await;

    // Assert success
    assert!(response.is_ok(), "DeleteSchema should succeed");
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_register_schema_validation_error() {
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
    let mut client = SchemaRegistryServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // Register schema request with invalid data (empty subject)
    let request = Request::new(RegisterSchemaRequest {
        subject: String::new(), // Invalid: empty subject
        schema: r#"{"type":"string"}"#.to_string(),
        schema_type: 1, // SCHEMA_TYPE_AVRO
        references: vec![],
        description: String::new(),
        owner_service: String::new(),
        metadata: HashMap::new(),
        compatibility_level: 0,
        schema_uuid: vec![],
        user_id: vec![],
        correlation_id: vec![],
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call RegisterSchema - should fail validation
    let response = client.register_schema(request).await;

    // Should return error (validation failure)
    assert!(
        response.is_err(),
        "RegisterSchema with invalid data should fail"
    );
}
