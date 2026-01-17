//! Unit tests for StreamProcessingHandler
//!
//! Tests gRPC request/response conversions (Proto ↔ Domain)

#[cfg(test)]
mod tests {
    use crate::helpers::generators::test_uuid_bytes;
    use service_22_kafka_messaging::application::models::stream_processing::{
        CreateStreamProcessorData, CreateStreamProcessorRequest, DeleteStreamProcessorData,
        DeleteStreamProcessorRequest, GetStreamProcessorStatusRequest, ListStreamProcessorsRequest,
    };
    use service_22_kafka_messaging::usc::kafka::v1 as proto;
    use std::collections::HashMap;

    #[test]
    fn test_proto_to_domain_create_stream_processor_request() {
        let mut parameters = HashMap::new();
        parameters.insert("param1".to_string(), "value1".to_string());

        let proto_request = proto::CreateStreamProcessorRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            processor_name: "test-processor".to_string(),
            description: "Test processor".to_string(),
            input_topic: "input-topic".to_string(),
            output_topic: "output-topic".to_string(),
            processor_type: 1,
            processor_config: "config-data".to_string(),
            owner_service: "test-service".to_string(),
            parameters: parameters.clone(),
            parallelism: 4,
            state_store: "state-store".to_string(),
            dependencies: vec!["dep1".to_string(), "dep2".to_string()],
            processor_id: test_uuid_bytes("proc-1"),
            user_id: test_uuid_bytes("user-1"),
        };

        let domain_request: CreateStreamProcessorRequest = proto_request.into();

        assert_eq!(domain_request.processor_name, "test-processor");
        assert_eq!(domain_request.description, "Test processor");
        assert_eq!(domain_request.input_topic, "input-topic");
        assert_eq!(domain_request.output_topic, "output-topic");
        assert_eq!(domain_request.processor_type, 1);
        assert_eq!(domain_request.parallelism, 4);
        assert_eq!(domain_request.dependencies.len(), 2);
    }

    #[test]
    fn test_proto_to_domain_create_stream_processor_request_minimal() {
        let proto_request = proto::CreateStreamProcessorRequest {
            correlation_id: test_uuid_bytes("corr-2"),
            processor_name: "minimal-processor".to_string(),
            description: "".to_string(),
            input_topic: "input".to_string(),
            output_topic: "output".to_string(),
            processor_type: 0,
            processor_config: "".to_string(),
            owner_service: "service".to_string(),
            parameters: HashMap::new(),
            parallelism: 1,
            state_store: "".to_string(),
            dependencies: vec![],
            processor_id: test_uuid_bytes("proc-2"),
            user_id: test_uuid_bytes("user-2"),
        };

        let domain_request: CreateStreamProcessorRequest = proto_request.into();

        assert_eq!(domain_request.description, "");
        assert_eq!(domain_request.parameters.len(), 0);
        assert_eq!(domain_request.dependencies.len(), 0);
    }

    #[test]
    fn test_proto_to_domain_delete_stream_processor_request() {
        let proto_request = proto::DeleteStreamProcessorRequest {
            correlation_id: test_uuid_bytes("corr-3"),
            processor_id: test_uuid_bytes("proc-3"),
            force: true,
            reason: Some("Test deletion".to_string()),
            user_id: test_uuid_bytes("user-3"),
        };

        let domain_request: DeleteStreamProcessorRequest = proto_request.into();

        assert!(domain_request.force);
        assert_eq!(domain_request.reason, Some("Test deletion".to_string()));
    }

    #[test]
    fn test_proto_to_domain_list_stream_processors_request() {
        let proto_request = proto::ListStreamProcessorsRequest {
            correlation_id: test_uuid_bytes("corr-4"),
            pattern: "test-*".to_string(),
            owner_service: Some("test-service".to_string()),
            status: 1,
            include_inactive: false,
        };

        let domain_request: ListStreamProcessorsRequest = proto_request.into();

        assert_eq!(domain_request.pattern, "test-*");
        assert_eq!(
            domain_request.owner_service,
            Some("test-service".to_string())
        );
        assert_eq!(domain_request.status, 1);
        assert!(!domain_request.include_inactive);
    }

    #[test]
    fn test_proto_to_domain_get_stream_processor_status_request() {
        let proto_request = proto::GetStreamProcessorStatusRequest {
            correlation_id: test_uuid_bytes("corr-5"),
            processor_id: test_uuid_bytes("proc-5"),
            include_metrics: true,
            include_logs: true,
        };

        let domain_request: GetStreamProcessorStatusRequest = proto_request.into();

        assert!(domain_request.include_metrics);
        assert!(domain_request.include_logs);
    }

    #[test]
    fn test_domain_to_proto_create_stream_processor_data() {
        let processor_id = test_uuid_bytes("proc-1");

        let domain_data = CreateStreamProcessorData {
            processor_id: processor_id.clone(),
            created_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
            processor_info: None,
        };

        let proto_data: proto::CreateStreamProcessorData = domain_data.into();

        assert_eq!(proto_data.processor_id, processor_id);
        assert!(proto_data.created_at.is_some());
    }

    #[test]
    fn test_domain_to_proto_delete_stream_processor_data() {
        let domain_data = DeleteStreamProcessorData {
            success: true,
            deleted_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
        };

        let proto_data: proto::DeleteStreamProcessorData = domain_data.into();

        assert!(proto_data.success);
        assert!(proto_data.deleted_at.is_some());
    }
}
