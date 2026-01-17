//! Unit tests for SchemaRegistry models
//!
//! Tests validation methods and edge cases following tests-old pattern.

use service_22_kafka_messaging::application::models::schema_registry::*;
use std::collections::HashMap;

/// Helper to generate test UUID bytes from a name (consistent, deterministic)
fn test_uuid_bytes(name: &str) -> Vec<u8> {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut hasher = DefaultHasher::new();
    name.hash(&mut hasher);
    let hash = hasher.finish();
    let mut bytes = vec![0u8; 16];
    bytes[0..8].copy_from_slice(&hash.to_be_bytes());
    bytes[8..16].copy_from_slice(&hash.to_le_bytes());
    bytes
}

// ============================================================================
// RegisterSchemaRequest Tests
// ============================================================================

#[test]
fn test_register_schema_request_validation_success() {
    let request = RegisterSchemaRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        subject: "test-subject".to_string(),
        schema: r#"{"type":"record","name":"Test"}"#.to_string(),
        schema_type: 0, // AVRO
        references: vec![],
        description: "Test schema".to_string(),
        owner_service: "service-22".to_string(),
        metadata: HashMap::new(),
        compatibility_level: 0, // BACKWARD
        schema_uuid: test_uuid_bytes("schema-uuid"),
        user_id: test_uuid_bytes("user-id"),
    };
    assert!(request.validate().is_ok());
}

#[test]
fn test_register_schema_request_validation_empty_subject() {
    let request = RegisterSchemaRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        subject: "".to_string(),
        schema: r#"{"type":"record"}"#.to_string(),
        schema_type: 0,
        references: vec![],
        description: "".to_string(),
        owner_service: "".to_string(),
        metadata: HashMap::new(),
        compatibility_level: 0,
        schema_uuid: test_uuid_bytes("schema-uuid"),
        user_id: test_uuid_bytes("user-id"),
    };
    let result = request.validate();
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("subject"));
}

#[test]
fn test_register_schema_request_validation_empty_schema() {
    let request = RegisterSchemaRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        subject: "test-subject".to_string(),
        schema: "".to_string(),
        schema_type: 0,
        references: vec![],
        description: "".to_string(),
        owner_service: "".to_string(),
        metadata: HashMap::new(),
        compatibility_level: 0,
        schema_uuid: test_uuid_bytes("schema-uuid"),
        user_id: test_uuid_bytes("user-id"),
    };
    let result = request.validate();
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("schema"));
}

#[test]
fn test_register_schema_request_with_all_options() {
    let mut metadata = HashMap::new();
    metadata.insert("author".to_string(), "test-author".to_string());
    metadata.insert("version".to_string(), "1.0.0".to_string());

    let request = RegisterSchemaRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        subject: "test-subject-full".to_string(),
        schema: r#"{"type":"record","name":"FullTest","fields":[{"name":"id","type":"string"}]}"#
            .to_string(),
        schema_type: 0, // AVRO
        references: vec!["ref1".to_string(), "ref2".to_string()],
        description: "Full test schema with all options".to_string(),
        owner_service: "service-22".to_string(),
        metadata: metadata.clone(),
        compatibility_level: 1, // FORWARD
        schema_uuid: test_uuid_bytes("schema-uuid-full"),
        user_id: test_uuid_bytes("user-id-full"),
    };
    assert!(request.validate().is_ok());
    assert_eq!(request.references.len(), 2);
    assert_eq!(request.metadata.len(), 2);
}

// ============================================================================
// GetSchemaRequest Tests
// ============================================================================

#[test]
fn test_get_schema_request_validation_success() {
    let request = GetSchemaRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        subject: "test-subject".to_string(),
        version: 1,
        schema_id: 123,
        include_metadata: true,
    };
    assert!(request.validate().is_ok());
}

#[test]
fn test_get_schema_request_validation_empty_subject() {
    let request = GetSchemaRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        subject: "".to_string(),
        version: 0,
        schema_id: 0,
        include_metadata: false,
    };
    let result = request.validate();
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("subject"));
}

#[test]
fn test_get_schema_request_with_version() {
    let request = GetSchemaRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        subject: "test-subject".to_string(),
        version: 2,
        schema_id: 0,
        include_metadata: false,
    };
    assert!(request.validate().is_ok());
    assert_eq!(request.version, 2);
}

#[test]
fn test_get_schema_request_with_schema_id() {
    let request = GetSchemaRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        subject: "test-subject".to_string(),
        version: 0,
        schema_id: 456,
        include_metadata: true,
    };
    assert!(request.validate().is_ok());
    assert_eq!(request.schema_id, 456);
    assert!(request.include_metadata);
}

// ============================================================================
// ListSchemasRequest Tests
// ============================================================================

#[test]
fn test_list_schemas_request_validation_success() {
    let request = ListSchemasRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        pattern: "test-*".to_string(),
        owner_service: "service-22".to_string(),
        schema_type: 0, // AVRO
        include_deleted: false,
    };
    assert!(request.validate().is_ok());
}

#[test]
fn test_list_schemas_request_with_pattern() {
    let request = ListSchemasRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        pattern: "user-*".to_string(),
        owner_service: "".to_string(),
        schema_type: 0,
        include_deleted: false,
    };
    assert!(request.validate().is_ok());
    assert_eq!(request.pattern, "user-*");
}

#[test]
fn test_list_schemas_request_include_deleted() {
    let request = ListSchemasRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        pattern: "".to_string(),
        owner_service: "".to_string(),
        schema_type: 0,
        include_deleted: true,
    };
    assert!(request.validate().is_ok());
    assert!(request.include_deleted);
}

// ============================================================================
// DeleteSchemaRequest Tests
// ============================================================================

#[test]
fn test_delete_schema_request_validation_success() {
    let request = DeleteSchemaRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        subject: "test-subject".to_string(),
        version: 1,
        permanent: true,
        reason: "Test deletion".to_string(),
        user_id: test_uuid_bytes("user-id"),
    };
    assert!(request.validate().is_ok());
}

#[test]
fn test_delete_schema_request_validation_empty_subject() {
    let request = DeleteSchemaRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        subject: "".to_string(),
        version: 1,
        permanent: false,
        reason: "".to_string(),
        user_id: test_uuid_bytes("user-id"),
    };
    let result = request.validate();
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("subject"));
}

#[test]
fn test_delete_schema_request_with_permanent_flag() {
    let request = DeleteSchemaRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        subject: "test-subject".to_string(),
        version: 2,
        permanent: true,
        reason: "Permanent deletion for testing".to_string(),
        user_id: test_uuid_bytes("user-id"),
    };
    assert!(request.validate().is_ok());
    assert!(request.permanent);
    assert_eq!(request.version, 2);
}

// ============================================================================
// CheckSchemaCompatibilityRequest Tests
// ============================================================================

#[test]
fn test_check_schema_compatibility_request_validation_success() {
    let request = CheckSchemaCompatibilityRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        subject: "test-subject".to_string(),
        schema: r#"{"type":"record","name":"Test"}"#.to_string(),
        schema_type: 0, // AVRO
        references: vec![],
        compatibility_level: 0, // BACKWARD
    };
    assert!(request.validate().is_ok());
}

#[test]
fn test_check_schema_compatibility_request_validation_empty_subject() {
    let request = CheckSchemaCompatibilityRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        subject: "".to_string(),
        schema: r#"{"type":"record"}"#.to_string(),
        schema_type: 0,
        references: vec![],
        compatibility_level: 0,
    };
    let result = request.validate();
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("subject"));
}

#[test]
fn test_check_schema_compatibility_request_validation_empty_schema() {
    let request = CheckSchemaCompatibilityRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        subject: "test-subject".to_string(),
        schema: "".to_string(),
        schema_type: 0,
        references: vec![],
        compatibility_level: 0,
    };
    let result = request.validate();
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("schema"));
}

#[test]
fn test_check_schema_compatibility_request_with_references() {
    let request = CheckSchemaCompatibilityRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        subject: "test-subject".to_string(),
        schema: r#"{"type":"record","name":"Test"}"#.to_string(),
        schema_type: 0,
        references: vec!["ref1".to_string(), "ref2".to_string(), "ref3".to_string()],
        compatibility_level: 1, // FORWARD
    };
    assert!(request.validate().is_ok());
    assert_eq!(request.references.len(), 3);
    assert_eq!(request.compatibility_level, 1);
}
