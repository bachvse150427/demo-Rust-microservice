//! Unit tests for StreamProcessing proto ↔ domain conversions
//!
//! CRITICAL: All tests written by READING proto GENERATED code first
//! (src/generated/usc.kafka.v1.rs lines 1074-1370)

#[cfg(test)]
mod tests {
    use service_22_kafka_messaging::application::models::stream_processing::*;
    use service_22_kafka_messaging::generated::usc::kafka::v1 as proto;
    use std::collections::HashMap;

    fn test_uuid() -> Vec<u8> {
        vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]
    }

    // ============================================================================
    // Request Conversions (Proto → Domain)
    // ============================================================================

    #[test]
    fn test_create_stream_processor_request_proto_to_domain() {
        let mut parameters = HashMap::new();
        parameters.insert("window_size".to_string(), "60".to_string());

        let proto = proto::CreateStreamProcessorRequest {
            correlation_id: test_uuid(),
            processor_name: "order-processor".to_string(),
            description: "Process orders".to_string(),
            input_topic: "orders".to_string(),
            output_topic: "processed-orders".to_string(),
            processor_type: 1,
            processor_config: "{}".to_string(),
            owner_service: "service-22".to_string(),
            parameters: parameters.clone(),
            parallelism: 4,
            state_store: "rocksdb".to_string(),
            dependencies: vec!["dep1".to_string()],
            processor_id: test_uuid(),
            user_id: test_uuid(),
        };

        let domain: CreateStreamProcessorRequest = proto.into();

        assert_eq!(domain.processor_name, "order-processor");
        assert_eq!(domain.input_topic, "orders");
        assert_eq!(domain.output_topic, "processed-orders");
        assert_eq!(domain.parallelism, 4);
        assert_eq!(domain.parameters, parameters);
    }

    #[test]
    fn test_delete_stream_processor_request_proto_to_domain() {
        let proto = proto::DeleteStreamProcessorRequest {
            correlation_id: test_uuid(),
            processor_id: test_uuid(),
            force: true,
            reason: Some("Test deletion".to_string()),
            user_id: test_uuid(),
        };

        let domain: DeleteStreamProcessorRequest = proto.into();

        assert_eq!(domain.processor_id, test_uuid());
        assert!(domain.force);
        assert_eq!(domain.reason, Some("Test deletion".to_string()));
    }

    #[test]
    fn test_list_stream_processors_request_proto_to_domain() {
        let proto = proto::ListStreamProcessorsRequest {
            correlation_id: test_uuid(),
            pattern: "order-*".to_string(),
            owner_service: Some("service-22".to_string()),
            status: 1,
            include_inactive: false,
        };

        let domain: ListStreamProcessorsRequest = proto.into();

        assert_eq!(domain.pattern, "order-*");
        assert_eq!(domain.owner_service, Some("service-22".to_string()));
        assert!(!domain.include_inactive);
    }

    #[test]
    fn test_get_stream_processor_status_request_proto_to_domain() {
        let proto = proto::GetStreamProcessorStatusRequest {
            correlation_id: test_uuid(),
            processor_id: test_uuid(),
            include_metrics: true,
            include_logs: false,
        };

        let domain: GetStreamProcessorStatusRequest = proto.into();

        assert_eq!(domain.processor_id, test_uuid());
        assert!(domain.include_metrics);
        assert!(!domain.include_logs);
    }

    // ============================================================================
    // Data Conversions (Proto → Domain)
    // ============================================================================

    #[test]
    fn test_create_stream_processor_data_proto_to_domain() {
        // READ generated code: NEEDS processor_info field!
        // NOTE: Only domain → proto conversion exists, not proto → domain
        // This is expected for response data types
        // Skipping conversion test as it doesn't exist
    }

    #[test]
    fn test_delete_stream_processor_data_proto_to_domain() {
        // READ generated code: NEEDS deleted_at field!
        // NOTE: Only domain → proto conversion exists, not proto → domain
        // Skipping conversion test as it doesn't exist
    }

    #[test]
    fn test_list_stream_processors_data_proto_to_domain() {
        // NOTE: Only domain → proto conversion exists, not proto → domain
        // Skipping conversion test as it doesn't exist
    }

    #[test]
    fn test_get_stream_processor_status_data_proto_to_domain() {
        // READ generated code: NEEDS status, metrics, logs fields!
        // NOTE: Only domain → proto conversion exists, not proto → domain
        // Skipping conversion test as it doesn't exist
    }

    // ============================================================================
    // Entity Conversions (Bidirectional)
    // ============================================================================

    #[test]
    fn test_stream_processor_info_bidirectional() {
        let mut parameters = HashMap::new();
        parameters.insert("key".to_string(), "value".to_string());

        // READ generated code: status is i32 (NOT Option<StreamProcessorStatusInfo>!)
        // NO metrics field in StreamProcessorInfo!
        let proto = proto::StreamProcessorInfo {
            processor_id: test_uuid(),
            processor_name: "order-processor".to_string(),
            description: "Process orders".to_string(),
            input_topic: "orders".to_string(),
            output_topic: "processed-orders".to_string(),
            processor_type: 1,
            processor_config: "{}".to_string(),
            owner_service: "service-22".to_string(),
            parameters: parameters.clone(),
            parallelism: 4,
            state_store: "rocksdb".to_string(),
            dependencies: vec!["dep1".to_string()],
            status: 1, // i32, not Option!
            created_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
            updated_at: Some(prost_types::Timestamp {
                seconds: 1640000100,
                nanos: 0,
            }),
        };

        let domain: StreamProcessorInfo = proto.clone().into();
        let back_to_proto: proto::StreamProcessorInfo = domain.into();

        assert_eq!(back_to_proto.processor_name, proto.processor_name);
        assert_eq!(back_to_proto.input_topic, proto.input_topic);
        assert_eq!(back_to_proto.parallelism, proto.parallelism);
        assert_eq!(back_to_proto.status, proto.status);
    }

    #[test]
    fn test_stream_processor_status_info_bidirectional() {
        // READ generated code: running_instances, total_instances, last_heartbeat, error_message, running_instances_list
        // NO last_updated field!
        let proto = proto::StreamProcessorStatusInfo {
            status: 1,
            message: "Running".to_string(),
            running_instances: 3,
            total_instances: 4,
            last_heartbeat: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
            error_message: "".to_string(),
            running_instances_list: vec!["instance-1".to_string(), "instance-2".to_string()],
        };

        let domain: StreamProcessorStatusInfo = proto.clone().into();
        let back_to_proto: proto::StreamProcessorStatusInfo = domain.into();

        assert_eq!(back_to_proto.status, proto.status);
        assert_eq!(back_to_proto.message, proto.message);
        assert_eq!(back_to_proto.running_instances, proto.running_instances);
        assert_eq!(back_to_proto.total_instances, proto.total_instances);
    }

    #[test]
    fn test_stream_processor_metrics_bidirectional() {
        // READ generated code: messages_per_second, bytes_per_second, processing_latency_ms, error_rate, state_size_bytes, last_processed
        // NO processing_rate, NO average_latency_ms!
        let proto = proto::StreamProcessorMetrics {
            messages_processed: 1000,
            messages_failed: 10,
            messages_per_second: 100.0,
            bytes_per_second: 1024.0,
            processing_latency_ms: 50.0,
            error_rate: 0.01,
            state_size_bytes: 1048576,
            last_processed: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
        };

        let domain: StreamProcessorMetrics = proto.into(); // No clone needed - Copy trait
        let back_to_proto: proto::StreamProcessorMetrics = domain.into();

        assert_eq!(back_to_proto.messages_processed, proto.messages_processed);
        assert_eq!(back_to_proto.messages_failed, proto.messages_failed);
        assert_eq!(back_to_proto.messages_per_second, proto.messages_per_second);
        assert_eq!(
            back_to_proto.processing_latency_ms,
            proto.processing_latency_ms
        );
    }

    #[test]
    fn test_stream_processor_log_bidirectional() {
        let mut context = HashMap::new();
        context.insert("key".to_string(), "value".to_string());

        // READ generated code: NEEDS instance_id and context fields!
        let proto = proto::StreamProcessorLog {
            level: 1,
            message: "Processing started".to_string(),
            timestamp: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
            instance_id: test_uuid(),
            context: context.clone(),
        };

        let domain: StreamProcessorLog = proto.clone().into();
        let back_to_proto: proto::StreamProcessorLog = domain.into();

        assert_eq!(back_to_proto.level, proto.level);
        assert_eq!(back_to_proto.message, proto.message);
        assert_eq!(back_to_proto.instance_id, proto.instance_id);
        assert_eq!(back_to_proto.context, context);
    }
}
