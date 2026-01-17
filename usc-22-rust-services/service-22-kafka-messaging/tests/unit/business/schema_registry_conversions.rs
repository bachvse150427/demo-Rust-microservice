//! Unit tests for SchemaRegistry proto ↔ domain conversions
//!
//! Tests that proto → domain and domain → proto conversions work correctly
//! using DIRECT ASSIGNMENT (no logic, no transformations).

#[cfg(test)]
mod tests {
    use service_22_kafka_messaging::application::models::schema_registry::*;
    use service_22_kafka_messaging::generated::usc::kafka::v1 as proto;
    use std::collections::HashMap;

    fn test_uuid() -> Vec<u8> {
        vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]
    }

    // ========================================================================
    // Request Conversions: Proto → Domain
    // ========================================================================

    #[test]
    fn test_register_schema_request_proto_to_domain() {
        let mut metadata = HashMap::new();
        metadata.insert("key1".to_string(), "value1".to_string());

        let proto = proto::RegisterSchemaRequest {
            correlation_id: test_uuid(),
            subject: "test-subject".to_string(),
            schema: r#"{"type":"record","name":"Test"}"#.to_string(),
            schema_type: 0,
            references: vec![],
            description: "Test schema".to_string(),
            owner_service: "test-service".to_string(),
            metadata: metadata.clone(),
            compatibility_level: 1,
            schema_uuid: test_uuid(),
            user_id: test_uuid(),
        };

        let domain: RegisterSchemaRequest = proto.into();

        assert_eq!(domain.correlation_id, test_uuid());
        assert_eq!(domain.subject, "test-subject");
        assert_eq!(domain.schema_type, 0);
        assert_eq!(domain.compatibility_level, 1);
        assert_eq!(domain.metadata, metadata);
    }

    #[test]
    fn test_get_schema_request_proto_to_domain() {
        let proto = proto::GetSchemaRequest {
            correlation_id: test_uuid(),
            subject: "test-subject".to_string(),
            version: 1,
            schema_id: 123,
            include_metadata: true,
        };

        let domain: GetSchemaRequest = proto.into();

        assert_eq!(domain.correlation_id, test_uuid());
        assert_eq!(domain.subject, "test-subject");
        assert_eq!(domain.version, 1);
        assert_eq!(domain.schema_id, 123);
        assert!(domain.include_metadata);
    }

    #[test]
    fn test_list_schemas_request_proto_to_domain() {
        let proto = proto::ListSchemasRequest {
            correlation_id: test_uuid(),
            pattern: "test-*".to_string(), // String, not Option<String>
            owner_service: "test-service".to_string(), // String, not Option<String>
            schema_type: 0,                // i32, not Option<i32>
            include_deleted: false,
        };

        let domain: ListSchemasRequest = proto.into();

        assert_eq!(domain.correlation_id, test_uuid());
        assert_eq!(domain.pattern, "test-*".to_string()); // Compare String with String
        assert_eq!(domain.owner_service, "test-service".to_string()); // Compare String with String
        assert_eq!(domain.schema_type, 0); // Compare i32 with i32
        assert!(!domain.include_deleted);
    }

    #[test]
    fn test_delete_schema_request_proto_to_domain() {
        let proto = proto::DeleteSchemaRequest {
            correlation_id: test_uuid(),
            subject: "test-subject".to_string(),
            version: 1,
            permanent: true,
            reason: "Test deletion".to_string(),
            user_id: test_uuid(),
        };

        let domain: DeleteSchemaRequest = proto.into();

        assert_eq!(domain.correlation_id, test_uuid());
        assert_eq!(domain.subject, "test-subject");
        assert_eq!(domain.version, 1);
        assert!(domain.permanent);
        assert_eq!(domain.reason, "Test deletion");
    }

    #[test]
    fn test_check_compatibility_request_proto_to_domain() {
        let proto = proto::CheckSchemaCompatibilityRequest {
            correlation_id: test_uuid(),
            subject: "test-subject".to_string(),
            schema: r#"{"type":"record"}"#.to_string(),
            schema_type: 0,
            references: vec![],
            compatibility_level: 1,
        };

        let domain: CheckSchemaCompatibilityRequest = proto.into();

        assert_eq!(domain.correlation_id, test_uuid());
        assert_eq!(domain.subject, "test-subject");
        assert_eq!(domain.schema_type, 0);
        assert_eq!(domain.compatibility_level, 1);
    }

    // ========================================================================
    // Domain Models: Proto ↔ Domain (Bidirectional)
    // ========================================================================

    #[test]
    fn test_schema_info_proto_to_domain() {
        let mut metadata = HashMap::new();
        metadata.insert("key1".to_string(), "value1".to_string());

        let proto = proto::SchemaInfo {
            schema_id: 123,
            subject: "test-subject".to_string(),
            version: 1,
            schema: r#"{"type":"record"}"#.to_string(),
            schema_type: 0,
            references: vec![],
            description: "Test schema".to_string(),
            owner_service: "test-service".to_string(),
            metadata: metadata.clone(),
            compatibility_level: 1,
            status: 1,
            created_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
            updated_at: Some(prost_types::Timestamp {
                seconds: 1640000100,
                nanos: 0,
            }),
            schema_uuid: test_uuid(),
        };

        let domain: SchemaInfo = proto.into();

        assert_eq!(domain.schema_id, 123);
        assert_eq!(domain.subject, "test-subject");
        assert_eq!(domain.version, 1);
        assert_eq!(domain.schema_type, 0);
        assert_eq!(domain.metadata, metadata);
        assert_eq!(domain.status, 1);
    }

    #[test]
    fn test_schema_info_domain_to_proto() {
        let mut metadata = HashMap::new();
        metadata.insert("key1".to_string(), "value1".to_string());

        let domain = SchemaInfo {
            schema_id: 123,
            subject: "test-subject".to_string(),
            version: 1,
            schema: r#"{"type":"record"}"#.to_string(),
            schema_type: 0,
            references: vec![],
            description: "Test schema".to_string(),
            owner_service: "test-service".to_string(),
            metadata: metadata.clone(),
            compatibility_level: 1,
            status: 1,
            created_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
            updated_at: Some(prost_types::Timestamp {
                seconds: 1640000100,
                nanos: 0,
            }),
            schema_uuid: test_uuid(),
        };

        let proto: proto::SchemaInfo = domain.into();

        assert_eq!(proto.schema_id, 123);
        assert_eq!(proto.subject, "test-subject");
        assert_eq!(proto.version, 1);
        assert_eq!(proto.metadata, metadata);
    }

    #[test]
    fn test_schema_references_bidirectional() {
        let proto = proto::SchemaReferences {
            references: vec!["ref1".to_string(), "ref2".to_string()],
        };

        let domain: SchemaReferences = proto.clone().into();
        let back_to_proto: proto::SchemaReferences = domain.into();

        assert_eq!(back_to_proto.references, proto.references);
    }

    #[test]
    fn test_schema_metadata_bidirectional() {
        let mut metadata = HashMap::new();
        metadata.insert("key1".to_string(), "value1".to_string());
        metadata.insert("key2".to_string(), "value2".to_string());

        let proto = proto::SchemaMetadata {
            metadata: metadata.clone(),
        };

        let domain: SchemaMetadata = proto.clone().into();
        let back_to_proto: proto::SchemaMetadata = domain.into();

        assert_eq!(back_to_proto.metadata, metadata);
    }

    // ========================================================================
    // Data Types: Domain → Proto
    // ========================================================================

    #[test]
    fn test_register_schema_data_domain_to_proto() {
        let domain = RegisterSchemaData {
            schema_id: 123,
            version: 1,
            schema_uuid: test_uuid(),
            registered_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
            schema_info: None,
        };

        let proto: proto::RegisterSchemaData = domain.into();

        assert_eq!(proto.schema_id, 123);
        assert_eq!(proto.version, 1);
        assert_eq!(proto.schema_uuid, test_uuid());
        assert!(proto.schema_info.is_none());
    }

    #[test]
    fn test_get_schema_data_domain_to_proto() {
        let domain = GetSchemaData {
            schema_info: None,
            schema: "".to_string(),
            version: 1,
            schema_id: 123,
            schema_type: 0,
            references: vec![],
            metadata: HashMap::new(),
            created_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
            schema_uuid: test_uuid(),
        };

        let proto: proto::GetSchemaData = domain.into();

        assert_eq!(proto.version, 1);
        assert_eq!(proto.schema_id, 123);
        assert_eq!(proto.schema_type, 0);
    }

    #[test]
    fn test_list_schemas_data_domain_to_proto() {
        let domain = ListSchemasData {
            schemas: vec![],
            total_count: 0,
        };

        let proto: proto::ListSchemasData = domain.into();

        assert_eq!(proto.schemas.len(), 0);
        assert_eq!(proto.total_count, 0);
    }

    #[test]
    fn test_delete_schema_data_domain_to_proto() {
        let domain = DeleteSchemaData {
            success: true,
            deleted_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
        };

        let proto: proto::DeleteSchemaData = domain.into();

        assert!(proto.success);
        assert!(proto.deleted_at.is_some());
    }

    #[test]
    fn test_check_compatibility_data_domain_to_proto() {
        let domain = CheckSchemaCompatibilityData {
            compatible: true,
            errors: vec![],
            compatibility_level: 1,
        };

        let proto: proto::CheckSchemaCompatibilityData = domain.into();

        assert!(proto.compatible);
        assert_eq!(proto.errors.len(), 0);
        assert_eq!(proto.compatibility_level, 1);
    }
}
