//! Unit tests for SchemaRegistry business logic
//!
//! Tests business logic for schema registry operations

#[cfg(test)]
mod tests {
    use service_22_kafka_messaging::application::models::schema_registry::{
        CheckSchemaCompatibilityRequest, GetSchemaRequest, RegisterSchemaRequest,
    };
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

    #[test]
    fn test_register_schema_business_logic() {
        let schema_uuid = test_uuid_bytes("schema-1");
        let user_id = test_uuid_bytes("user-1");
        let correlation_id = test_uuid_bytes("corr-1");

        let request = RegisterSchemaRequest {
            correlation_id: correlation_id.clone(),
            subject: "test-subject".to_string(),
            schema: r#"{"type":"record","name":"Test","fields":[]}"#.to_string(),
            schema_type: 0, // AVRO = 0
            references: vec![],
            description: "Test schema".to_string(),
            owner_service: "test-service".to_string(),
            metadata: HashMap::new(),
            compatibility_level: 1, // BACKWARD = 1
            schema_uuid: schema_uuid.clone(),
            user_id: user_id.clone(),
        };

        assert!(request.validate().is_ok());
        assert_eq!(request.subject, "test-subject");
    }

    #[test]
    fn test_get_schema_business_logic() {
        let correlation_id = test_uuid_bytes("corr-1");

        let request = GetSchemaRequest {
            correlation_id: correlation_id.clone(),
            subject: "test-subject".to_string(),
            version: 1,
            schema_id: 0,
            include_metadata: true,
        };

        assert!(request.validate().is_ok());
        assert_eq!(request.version, 1);
    }

    #[test]
    fn test_check_compatibility_business_logic() {
        let correlation_id = test_uuid_bytes("corr-1");

        let request = CheckSchemaCompatibilityRequest {
            correlation_id: correlation_id.clone(),
            subject: "test-subject".to_string(),
            schema: r#"{"type":"record","name":"Test","fields":[]}"#.to_string(),
            schema_type: 0, // AVRO = 0
            references: vec![],
            compatibility_level: 1, // BACKWARD = 1
        };

        assert!(request.validate().is_ok());
        assert_eq!(request.subject, "test-subject");
    }
}
