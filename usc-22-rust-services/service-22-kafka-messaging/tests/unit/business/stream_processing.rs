//! Unit tests for StreamProcessing business logic
//!
//! Tests business logic validation for stream processing operations

#[cfg(test)]
mod tests {
    use service_22_kafka_messaging::application::models::stream_processing::*;
    use std::collections::HashMap;

    /// Helper to generate test UUID bytes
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
    // CreateStreamProcessorRequest Validation Tests
    // ============================================================================

    #[test]
    fn test_create_stream_processor_request_validation_success() {
        let mut parameters = HashMap::new();
        parameters.insert("window_size".to_string(), "60".to_string());

        let request = CreateStreamProcessorRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            processor_name: "order-processor".to_string(),
            description: "Process orders".to_string(),
            input_topic: "orders".to_string(),
            output_topic: "processed-orders".to_string(),
            processor_type: 1,
            processor_config: "{}".to_string(),
            owner_service: "service-22".to_string(),
            parameters,
            parallelism: 4,
            state_store: "rocksdb".to_string(),
            dependencies: vec!["dep1".to_string()],
            processor_id: test_uuid_bytes("proc-1"),
            user_id: test_uuid_bytes("user-1"),
        };

        assert!(request.validate().is_ok());
        assert_eq!(request.processor_name, "order-processor");
        assert_eq!(request.input_topic, "orders");
        assert_eq!(request.output_topic, "processed-orders");
    }

    #[test]
    fn test_create_stream_processor_request_validation_empty_processor_name() {
        let request = CreateStreamProcessorRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            processor_name: "".to_string(), // Empty - should fail
            description: "Process orders".to_string(),
            input_topic: "orders".to_string(),
            output_topic: "processed-orders".to_string(),
            processor_type: 1,
            processor_config: "{}".to_string(),
            owner_service: "service-22".to_string(),
            parameters: HashMap::new(),
            parallelism: 4,
            state_store: "rocksdb".to_string(),
            dependencies: vec![],
            processor_id: test_uuid_bytes("proc-1"),
            user_id: test_uuid_bytes("user-1"),
        };

        assert!(request.validate().is_err());
    }

    #[test]
    fn test_create_stream_processor_request_validation_empty_input_topic() {
        let request = CreateStreamProcessorRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            processor_name: "order-processor".to_string(),
            description: "Process orders".to_string(),
            input_topic: "".to_string(), // Empty - should fail
            output_topic: "processed-orders".to_string(),
            processor_type: 1,
            processor_config: "{}".to_string(),
            owner_service: "service-22".to_string(),
            parameters: HashMap::new(),
            parallelism: 4,
            state_store: "rocksdb".to_string(),
            dependencies: vec![],
            processor_id: test_uuid_bytes("proc-1"),
            user_id: test_uuid_bytes("user-1"),
        };

        assert!(request.validate().is_err());
    }

    #[test]
    fn test_create_stream_processor_request_validation_empty_output_topic() {
        let request = CreateStreamProcessorRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            processor_name: "order-processor".to_string(),
            description: "Process orders".to_string(),
            input_topic: "orders".to_string(),
            output_topic: "".to_string(), // Empty - should fail
            processor_type: 1,
            processor_config: "{}".to_string(),
            owner_service: "service-22".to_string(),
            parameters: HashMap::new(),
            parallelism: 4,
            state_store: "rocksdb".to_string(),
            dependencies: vec![],
            processor_id: test_uuid_bytes("proc-1"),
            user_id: test_uuid_bytes("user-1"),
        };

        assert!(request.validate().is_err());
    }

    #[test]
    fn test_create_stream_processor_request_with_dependencies() {
        let request = CreateStreamProcessorRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            processor_name: "order-processor".to_string(),
            description: "Process orders".to_string(),
            input_topic: "orders".to_string(),
            output_topic: "processed-orders".to_string(),
            processor_type: 1,
            processor_config: "{}".to_string(),
            owner_service: "service-22".to_string(),
            parameters: HashMap::new(),
            parallelism: 4,
            state_store: "rocksdb".to_string(),
            dependencies: vec!["dep1".to_string(), "dep2".to_string()],
            processor_id: test_uuid_bytes("proc-1"),
            user_id: test_uuid_bytes("user-1"),
        };

        assert!(request.validate().is_ok());
        assert_eq!(request.dependencies.len(), 2);
    }

    // ============================================================================
    // DeleteStreamProcessorRequest Validation Tests
    // ============================================================================

    #[test]
    fn test_delete_stream_processor_request_validation_success() {
        let request = DeleteStreamProcessorRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            processor_id: test_uuid_bytes("proc-1"),
            force: true,
            reason: Some("Test deletion".to_string()),
            user_id: test_uuid_bytes("user-1"),
        };

        assert!(request.validate().is_ok());
        assert!(request.force);
        assert_eq!(request.reason, Some("Test deletion".to_string()));
    }

    #[test]
    fn test_delete_stream_processor_request_validation_empty_processor_id() {
        let request = DeleteStreamProcessorRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            processor_id: vec![], // Empty - should fail
            force: false,
            reason: None,
            user_id: test_uuid_bytes("user-1"),
        };

        assert!(request.validate().is_err());
    }

    #[test]
    fn test_delete_stream_processor_request_without_force() {
        let request = DeleteStreamProcessorRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            processor_id: test_uuid_bytes("proc-1"),
            force: false,
            reason: None,
            user_id: test_uuid_bytes("user-1"),
        };

        assert!(request.validate().is_ok());
        assert!(!request.force);
    }

    // ============================================================================
    // GetStreamProcessorStatusRequest Validation Tests
    // ============================================================================

    #[test]
    fn test_get_stream_processor_status_request_validation_success() {
        let request = GetStreamProcessorStatusRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            processor_id: test_uuid_bytes("proc-1"),
            include_metrics: true,
            include_logs: false,
        };

        assert!(request.validate().is_ok());
        assert!(request.include_metrics);
        assert!(!request.include_logs);
    }

    #[test]
    fn test_get_stream_processor_status_request_validation_empty_processor_id() {
        let request = GetStreamProcessorStatusRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            processor_id: vec![], // Empty - should fail
            include_metrics: true,
            include_logs: true,
        };

        assert!(request.validate().is_err());
    }

    #[test]
    fn test_get_stream_processor_status_request_with_all_includes() {
        let request = GetStreamProcessorStatusRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            processor_id: test_uuid_bytes("proc-1"),
            include_metrics: true,
            include_logs: true,
        };

        assert!(request.validate().is_ok());
        assert!(request.include_metrics);
        assert!(request.include_logs);
    }

    // ============================================================================
    // ListStreamProcessorsRequest Validation Tests
    // ============================================================================

    #[test]
    fn test_list_stream_processors_request_validation_success() {
        let request = ListStreamProcessorsRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            pattern: "order-*".to_string(),
            owner_service: Some("service-22".to_string()),
            status: 1,
            include_inactive: false,
        };

        assert!(request.validate().is_ok());
        assert_eq!(request.pattern, "order-*");
        assert_eq!(request.owner_service, Some("service-22".to_string()));
    }

    #[test]
    fn test_list_stream_processors_request_with_empty_pattern() {
        let request = ListStreamProcessorsRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            pattern: "".to_string(),
            owner_service: None,
            status: 0,
            include_inactive: true,
        };

        assert!(request.validate().is_ok());
        assert!(request.include_inactive);
    }

    #[test]
    fn test_list_stream_processors_request_include_inactive() {
        let request = ListStreamProcessorsRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            pattern: "*".to_string(),
            owner_service: None,
            status: 0,
            include_inactive: true,
        };

        assert!(request.validate().is_ok());
        assert!(request.include_inactive);
    }
}
