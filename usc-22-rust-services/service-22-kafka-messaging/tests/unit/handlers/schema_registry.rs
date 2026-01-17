//! Unit tests for SchemaRegistryHandler
//!
//! Tests gRPC request/response conversions (Proto ↔ Domain)

use service_22_kafka_messaging::application::models::schema_registry::models::{
    CheckSchemaCompatibilityRequest, DeleteSchemaRequest, GetSchemaRequest, RegisterSchemaRequest,
    SchemaInfo,
};
use service_22_kafka_messaging::usc::kafka::v1::{
    CheckSchemaCompatibilityRequest as ProtoCheckSchemaCompatibilityRequest,
    DeleteSchemaRequest as ProtoDeleteSchemaRequest, GetSchemaRequest as ProtoGetSchemaRequest,
    RegisterSchemaRequest as ProtoRegisterSchemaRequest, SchemaInfo as ProtoSchemaInfo,
};
use std::collections::HashMap;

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

#[test]
fn test_proto_to_domain_register_schema_request() {
    let schema_uuid = test_uuid_bytes("schema-1");
    let user_id = test_uuid_bytes("user-1");
    let correlation_id = test_uuid_bytes("corr-1");

    let proto_request = ProtoRegisterSchemaRequest {
        correlation_id: correlation_id.clone(),
        subject: "test-subject".to_string(),
        schema: r#"{"type":"record","name":"Test"}"#.to_string(),
        schema_type: 1, // AVRO
        references: vec!["ref1".to_string()],
        description: "Test schema".to_string(),
        owner_service: "test-service".to_string(),
        metadata: {
            let mut m = HashMap::new();
            m.insert("author".to_string(), "test-author".to_string());
            m
        },
        compatibility_level: 1, // BACKWARD
        schema_uuid: schema_uuid.clone(),
        user_id: user_id.clone(),
    };

    let domain_request: RegisterSchemaRequest = proto_request.into();

    assert_eq!(domain_request.correlation_id, correlation_id);
    assert_eq!(domain_request.subject, "test-subject");
    assert_eq!(domain_request.schema_type, 1);
    assert_eq!(domain_request.references.len(), 1);
    assert_eq!(domain_request.description, "Test schema");
    assert_eq!(domain_request.compatibility_level, 1);
    assert_eq!(domain_request.schema_uuid, schema_uuid);
    assert_eq!(domain_request.user_id, user_id);
}

#[test]
fn test_proto_to_domain_register_schema_request_empty_fields() {
    let proto_request = ProtoRegisterSchemaRequest {
        correlation_id: Vec::new(),
        subject: "test-subject".to_string(),
        schema: r#"{"type":"record"}"#.to_string(),
        schema_type: 1,
        references: vec![],
        description: String::new(),
        owner_service: String::new(),
        metadata: HashMap::new(),
        compatibility_level: 0,
        schema_uuid: Vec::new(),
        user_id: Vec::new(),
    };

    let domain_request: RegisterSchemaRequest = proto_request.into();

    assert_eq!(domain_request.subject, "test-subject");
    assert_eq!(domain_request.description, "");
    assert_eq!(domain_request.owner_service, "");
    assert_eq!(domain_request.references.len(), 0);
}

#[test]
fn test_proto_to_domain_get_schema_request() {
    let correlation_id = test_uuid_bytes("get-schema");

    let proto_request = ProtoGetSchemaRequest {
        correlation_id: correlation_id.clone(),
        subject: "test-subject".to_string(),
        version: 1,
        schema_id: 0,
        include_metadata: true,
    };

    let domain_request: GetSchemaRequest = proto_request.into();

    assert_eq!(domain_request.correlation_id, correlation_id);
    assert_eq!(domain_request.subject, "test-subject");
    assert_eq!(domain_request.version, 1);
    assert!(domain_request.include_metadata);
}

#[test]
fn test_proto_to_domain_get_schema_request_with_schema_id() {
    let proto_request = ProtoGetSchemaRequest {
        correlation_id: Vec::new(),
        subject: "test-subject".to_string(),
        version: 0,
        schema_id: 123,
        include_metadata: false,
    };

    let domain_request: GetSchemaRequest = proto_request.into();

    assert_eq!(domain_request.subject, "test-subject");
    assert_eq!(domain_request.schema_id, 123);
    assert!(!domain_request.include_metadata);
}

#[test]
fn test_proto_to_domain_delete_schema_request() {
    let user_id = test_uuid_bytes("user-delete");
    let correlation_id = test_uuid_bytes("corr-delete");

    let proto_request = ProtoDeleteSchemaRequest {
        correlation_id: correlation_id.clone(),
        subject: "test-subject".to_string(),
        version: 1,
        permanent: false,
        reason: "Test deletion".to_string(),
        user_id: user_id.clone(),
    };

    let domain_request: DeleteSchemaRequest = proto_request.into();

    assert_eq!(domain_request.correlation_id, correlation_id);
    assert_eq!(domain_request.subject, "test-subject");
    assert_eq!(domain_request.version, 1);
    assert!(!domain_request.permanent);
    assert_eq!(domain_request.reason, "Test deletion");
    assert_eq!(domain_request.user_id, user_id);
}

#[test]
fn test_proto_to_domain_check_compatibility_request() {
    let correlation_id = test_uuid_bytes("compat");

    let proto_request = ProtoCheckSchemaCompatibilityRequest {
        correlation_id: correlation_id.clone(),
        subject: "test-subject".to_string(),
        schema: r#"{"type":"record","name":"Test"}"#.to_string(),
        schema_type: 1, // AVRO
        references: vec![],
        compatibility_level: 1, // BACKWARD
    };

    let domain_request: CheckSchemaCompatibilityRequest = proto_request.into();

    assert_eq!(domain_request.correlation_id, correlation_id);
    assert_eq!(domain_request.subject, "test-subject");
    assert_eq!(domain_request.schema_type, 1);
    assert_eq!(domain_request.compatibility_level, 1);
}

#[test]
fn test_schema_info_creation() {
    let schema_uuid = test_uuid_bytes("schema-info");

    let schema_info = SchemaInfo {
        schema_id: 456,
        subject: "test-subject".to_string(),
        version: 2,
        schema: r#"{"type":"string"}"#.to_string(),
        schema_type: 1, // AVRO
        references: vec!["ref1".to_string()],
        description: "Test schema".to_string(),
        owner_service: "test-service".to_string(),
        metadata: {
            let mut m = HashMap::new();
            m.insert("author".to_string(), "test-author".to_string());
            m
        },
        compatibility_level: 1, // BACKWARD
        status: 1,              // ACTIVE
        created_at: None,
        updated_at: None,
        schema_uuid: schema_uuid.clone(),
    };

    assert_eq!(schema_info.schema_id, 456);
    assert_eq!(schema_info.subject, "test-subject");
    assert_eq!(schema_info.version, 2);
    assert_eq!(schema_info.references.len(), 1);
    assert_eq!(schema_info.schema_uuid, schema_uuid);
}

#[test]
fn test_schema_info_proto_conversion() {
    let schema_uuid = test_uuid_bytes("schema-proto");

    let domain_schema = SchemaInfo {
        schema_id: 789,
        subject: "proto-subject".to_string(),
        version: 3,
        schema: r#"{"type":"int"}"#.to_string(),
        schema_type: 1,
        references: vec![],
        description: String::new(),
        owner_service: String::new(),
        metadata: HashMap::new(),
        compatibility_level: 0,
        status: 1,
        created_at: None,
        updated_at: None,
        schema_uuid: schema_uuid.clone(),
    };

    let proto_schema: ProtoSchemaInfo = domain_schema.into();

    assert_eq!(proto_schema.schema_id, 789);
    assert_eq!(proto_schema.subject, "proto-subject");
    assert_eq!(proto_schema.version, 3);
    assert_eq!(proto_schema.schema_uuid, schema_uuid);
}
