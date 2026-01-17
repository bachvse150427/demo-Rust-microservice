//! Unit tests for Stream Processing domain models
//!
//! Tests validation and edge cases following tests-old pattern

#[cfg(test)]
mod tests {
    use prost_types::Timestamp;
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

    /// Helper to create test timestamp
    fn test_timestamp(seconds: i64) -> Option<Timestamp> {
        Some(Timestamp { seconds, nanos: 0 })
    }

    // ========================================
    // StreamProcessorInfo Tests
    // ========================================

    #[test]
    fn test_stream_processor_info_creation() {
        let mut parameters = HashMap::new();
        parameters.insert("window_size".to_string(), "60".to_string());
        parameters.insert("aggregation_type".to_string(), "sum".to_string());

        let processor = StreamProcessorInfo {
            processor_id: test_uuid_bytes("processor-1"),
            processor_name: "user-activity-aggregator".to_string(),
            description: "Aggregates user activity events".to_string(),
            input_topic: "user-events".to_string(),
            output_topic: "user-activity-aggregated".to_string(),
            processor_type: 1, // Aggregation
            processor_config: r#"{"window":"tumbling","size":60}"#.to_string(),
            owner_service: "analytics-service".to_string(),
            parameters: parameters.clone(),
            parallelism: 4,
            state_store: "user-activity-state".to_string(),
            dependencies: vec!["user-events".to_string()],
            status: 1, // Running
            created_at: test_timestamp(1704067200),
            updated_at: test_timestamp(1704067200),
        };

        assert_eq!(processor.processor_name, "user-activity-aggregator");
        assert_eq!(processor.input_topic, "user-events");
        assert_eq!(processor.output_topic, "user-activity-aggregated");
        assert_eq!(processor.parallelism, 4);
        assert_eq!(processor.parameters.len(), 2);
        assert_eq!(processor.dependencies.len(), 1);
    }

    #[test]
    fn test_stream_processor_with_multiple_dependencies() {
        let processor = StreamProcessorInfo {
            processor_id: test_uuid_bytes("processor-multi"),
            processor_name: "order-enrichment".to_string(),
            description: "Enriches orders with user and product data".to_string(),
            input_topic: "orders".to_string(),
            output_topic: "orders-enriched".to_string(),
            processor_type: 2, // Join
            processor_config: r#"{"join_type":"left"}"#.to_string(),
            owner_service: "order-service".to_string(),
            parameters: HashMap::new(),
            parallelism: 8,
            state_store: "order-enrichment-state".to_string(),
            dependencies: vec![
                "orders".to_string(),
                "users".to_string(),
                "products".to_string(),
            ],
            status: 1,
            created_at: test_timestamp(1704067200),
            updated_at: test_timestamp(1704067200),
        };

        assert_eq!(processor.dependencies.len(), 3);
        assert!(processor.dependencies.contains(&"orders".to_string()));
        assert!(processor.dependencies.contains(&"users".to_string()));
        assert!(processor.dependencies.contains(&"products".to_string()));
    }

    #[test]
    fn test_stream_processor_with_complex_config() {
        let complex_config = r#"{
            "window": {
                "type": "sliding",
                "size": 300,
                "advance": 60
            },
            "aggregations": [
                {"field": "amount", "function": "sum"},
                {"field": "count", "function": "count"}
            ],
            "filters": {
                "status": "completed"
            }
        }"#;

        let processor = StreamProcessorInfo {
            processor_id: test_uuid_bytes("processor-complex"),
            processor_name: "transaction-analytics".to_string(),
            description: "Real-time transaction analytics".to_string(),
            input_topic: "transactions".to_string(),
            output_topic: "transaction-metrics".to_string(),
            processor_type: 1,
            processor_config: complex_config.to_string(),
            owner_service: "analytics-service".to_string(),
            parameters: HashMap::new(),
            parallelism: 16,
            state_store: "transaction-state".to_string(),
            dependencies: vec!["transactions".to_string()],
            status: 1,
            created_at: test_timestamp(1704067200),
            updated_at: test_timestamp(1704067200),
        };

        assert!(processor.processor_config.contains("sliding"));
        assert!(processor.processor_config.contains("aggregations"));
        assert_eq!(processor.parallelism, 16);
    }

    #[test]
    fn test_stream_processor_status_types() {
        // Test different status values
        let statuses = vec![
            (0, "Unknown"),
            (1, "Running"),
            (2, "Stopped"),
            (3, "Failed"),
            (4, "Paused"),
        ];

        for (status_code, _status_name) in statuses {
            let processor = StreamProcessorInfo {
                processor_id: test_uuid_bytes(&format!("processor-status-{}", status_code)),
                processor_name: "test-processor".to_string(),
                description: "Test".to_string(),
                input_topic: "input".to_string(),
                output_topic: "output".to_string(),
                processor_type: 1,
                processor_config: "{}".to_string(),
                owner_service: "test-service".to_string(),
                parameters: HashMap::new(),
                parallelism: 1,
                state_store: "state".to_string(),
                dependencies: vec![],
                status: status_code,
                created_at: test_timestamp(1704067200),
                updated_at: test_timestamp(1704067200),
            };

            assert_eq!(processor.status, status_code);
        }
    }

    #[test]
    fn test_stream_processor_with_high_parallelism() {
        let processor = StreamProcessorInfo {
            processor_id: test_uuid_bytes("processor-parallel"),
            processor_name: "high-throughput-processor".to_string(),
            description: "Processes high-volume events".to_string(),
            input_topic: "events".to_string(),
            output_topic: "processed-events".to_string(),
            processor_type: 3, // Filter
            processor_config: r#"{"filter":"status='active'"}"#.to_string(),
            owner_service: "event-service".to_string(),
            parameters: HashMap::new(),
            parallelism: 64,
            state_store: "".to_string(),
            dependencies: vec!["events".to_string()],
            status: 1,
            created_at: test_timestamp(1704067200),
            updated_at: test_timestamp(1704067200),
        };

        assert_eq!(processor.parallelism, 64);
    }

    // ========================================
    // StreamProcessorStatusInfo Tests
    // ========================================

    #[test]
    fn test_stream_processor_status_info_healthy() {
        let status = StreamProcessorStatusInfo {
            status: 1, // Running
            message: "All instances running".to_string(),
            running_instances: 4,
            total_instances: 4,
            last_heartbeat: test_timestamp(1704067200),
            error_message: "".to_string(),
            running_instances_list: vec![
                "instance-1".to_string(),
                "instance-2".to_string(),
                "instance-3".to_string(),
                "instance-4".to_string(),
            ],
        };

        assert_eq!(status.status, 1);
        assert_eq!(status.running_instances, status.total_instances);
        assert_eq!(status.running_instances_list.len(), 4);
        assert!(status.error_message.is_empty());
    }

    #[test]
    fn test_stream_processor_status_info_degraded() {
        let status = StreamProcessorStatusInfo {
            status: 4, // Degraded
            message: "Some instances failed".to_string(),
            running_instances: 2,
            total_instances: 4,
            last_heartbeat: test_timestamp(1704067200),
            error_message: "2 instances failed health check".to_string(),
            running_instances_list: vec!["instance-1".to_string(), "instance-2".to_string()],
        };

        assert_eq!(status.status, 4);
        assert!(status.running_instances < status.total_instances);
        assert_eq!(status.running_instances_list.len(), 2);
        assert!(!status.error_message.is_empty());
    }

    #[test]
    fn test_stream_processor_status_info_failed() {
        let status = StreamProcessorStatusInfo {
            status: 3, // Failed
            message: "All instances failed".to_string(),
            running_instances: 0,
            total_instances: 4,
            last_heartbeat: test_timestamp(1704067100),
            error_message: "Connection to Kafka lost".to_string(),
            running_instances_list: vec![],
        };

        assert_eq!(status.status, 3);
        assert_eq!(status.running_instances, 0);
        assert!(status.running_instances_list.is_empty());
        assert!(!status.error_message.is_empty());
    }

    #[test]
    fn test_stream_processor_status_heartbeat_tracking() {
        let recent_heartbeat = test_timestamp(1704067200);
        let old_heartbeat = test_timestamp(1704067100);

        let status_recent = StreamProcessorStatusInfo {
            status: 1,
            message: "Healthy".to_string(),
            running_instances: 4,
            total_instances: 4,
            last_heartbeat: recent_heartbeat,
            error_message: "".to_string(),
            running_instances_list: vec![],
        };

        let status_old = StreamProcessorStatusInfo {
            status: 3,
            message: "No heartbeat".to_string(),
            running_instances: 0,
            total_instances: 4,
            last_heartbeat: old_heartbeat,
            error_message: "Heartbeat timeout".to_string(),
            running_instances_list: vec![],
        };

        assert!(
            status_recent.last_heartbeat.unwrap().seconds
                > status_old.last_heartbeat.unwrap().seconds
        );
    }

    // ========================================
    // StreamProcessorMetrics Tests
    // ========================================

    #[test]
    fn test_stream_processor_metrics_healthy() {
        let metrics = StreamProcessorMetrics {
            messages_processed: 1000000,
            messages_failed: 10,
            messages_per_second: 1000.0,
            bytes_per_second: 1048576.0, // 1 MB/s
            processing_latency_ms: 5.5,
            error_rate: 0.00001,        // 0.001%
            state_size_bytes: 10485760, // 10 MB
            last_processed: test_timestamp(1704067200),
        };

        assert_eq!(metrics.messages_processed, 1000000);
        assert_eq!(metrics.messages_failed, 10);
        assert_eq!(metrics.messages_per_second, 1000.0);
        assert!(metrics.error_rate < 0.001);
        assert!(metrics.processing_latency_ms < 10.0);
    }

    #[test]
    fn test_stream_processor_metrics_high_throughput() {
        let metrics = StreamProcessorMetrics {
            messages_processed: 100000000,
            messages_failed: 1000,
            messages_per_second: 50000.0,
            bytes_per_second: 52428800.0, // 50 MB/s
            processing_latency_ms: 2.0,
            error_rate: 0.00001,
            state_size_bytes: 1073741824, // 1 GB
            last_processed: test_timestamp(1704067200),
        };

        assert_eq!(metrics.messages_processed, 100000000);
        assert_eq!(metrics.messages_per_second, 50000.0);
        assert_eq!(metrics.bytes_per_second, 52428800.0);
        assert_eq!(metrics.state_size_bytes, 1073741824);
    }

    #[test]
    fn test_stream_processor_metrics_error_rate_calculation() {
        // Test different error rates
        let low_error = StreamProcessorMetrics {
            messages_processed: 1000000,
            messages_failed: 10,
            messages_per_second: 1000.0,
            bytes_per_second: 1048576.0,
            processing_latency_ms: 5.0,
            error_rate: 0.00001, // 0.001%
            state_size_bytes: 10485760,
            last_processed: test_timestamp(1704067200),
        };

        let high_error = StreamProcessorMetrics {
            messages_processed: 1000000,
            messages_failed: 10000,
            messages_per_second: 1000.0,
            bytes_per_second: 1048576.0,
            processing_latency_ms: 5.0,
            error_rate: 0.01, // 1%
            state_size_bytes: 10485760,
            last_processed: test_timestamp(1704067200),
        };

        assert!(low_error.error_rate < high_error.error_rate);
        assert!(low_error.messages_failed < high_error.messages_failed);
    }

    #[test]
    fn test_stream_processor_metrics_latency_tracking() {
        let fast_processor = StreamProcessorMetrics {
            messages_processed: 1000000,
            messages_failed: 0,
            messages_per_second: 10000.0,
            bytes_per_second: 10485760.0,
            processing_latency_ms: 1.0,
            error_rate: 0.0,
            state_size_bytes: 1048576,
            last_processed: test_timestamp(1704067200),
        };

        let slow_processor = StreamProcessorMetrics {
            messages_processed: 1000000,
            messages_failed: 0,
            messages_per_second: 100.0,
            bytes_per_second: 104857.6,
            processing_latency_ms: 100.0,
            error_rate: 0.0,
            state_size_bytes: 1048576,
            last_processed: test_timestamp(1704067200),
        };

        assert!(fast_processor.processing_latency_ms < slow_processor.processing_latency_ms);
        assert!(fast_processor.messages_per_second > slow_processor.messages_per_second);
    }

    #[test]
    fn test_stream_processor_metrics_state_size_growth() {
        let small_state = StreamProcessorMetrics {
            messages_processed: 1000,
            messages_failed: 0,
            messages_per_second: 100.0,
            bytes_per_second: 102400.0,
            processing_latency_ms: 5.0,
            error_rate: 0.0,
            state_size_bytes: 1048576, // 1 MB
            last_processed: test_timestamp(1704067200),
        };

        let large_state = StreamProcessorMetrics {
            messages_processed: 1000000,
            messages_failed: 0,
            messages_per_second: 1000.0,
            bytes_per_second: 1048576.0,
            processing_latency_ms: 5.0,
            error_rate: 0.0,
            state_size_bytes: 1073741824, // 1 GB
            last_processed: test_timestamp(1704067200),
        };

        assert!(small_state.state_size_bytes < large_state.state_size_bytes);
        assert!(small_state.messages_processed < large_state.messages_processed);
    }

    // ========================================
    // StreamProcessorLog Tests
    // ========================================

    #[test]
    fn test_stream_processor_log_creation() {
        let mut context = HashMap::new();
        context.insert("partition".to_string(), "0".to_string());
        context.insert("offset".to_string(), "12345".to_string());

        let log = StreamProcessorLog {
            level: 1, // INFO
            message: "Processing message".to_string(),
            timestamp: test_timestamp(1704067200),
            instance_id: test_uuid_bytes("instance-1"),
            context: context.clone(),
        };

        assert_eq!(log.level, 1);
        assert_eq!(log.message, "Processing message");
        assert_eq!(log.context.len(), 2);
    }

    #[test]
    fn test_stream_processor_log_levels() {
        let levels = vec![
            (0, "DEBUG", "Debug message"),
            (1, "INFO", "Info message"),
            (2, "WARN", "Warning message"),
            (3, "ERROR", "Error message"),
        ];

        for (level_code, _level_name, message) in levels {
            let log = StreamProcessorLog {
                level: level_code,
                message: message.to_string(),
                timestamp: test_timestamp(1704067200),
                instance_id: test_uuid_bytes("instance-log"),
                context: HashMap::new(),
            };

            assert_eq!(log.level, level_code);
            assert_eq!(log.message, message);
        }
    }

    #[test]
    fn test_stream_processor_log_with_error_context() {
        let mut context = HashMap::new();
        context.insert("error_type".to_string(), "SerializationError".to_string());
        context.insert("message_key".to_string(), "user-123".to_string());
        context.insert("topic".to_string(), "user-events".to_string());
        context.insert("partition".to_string(), "5".to_string());
        context.insert("offset".to_string(), "98765".to_string());

        let log = StreamProcessorLog {
            level: 3, // ERROR
            message: "Failed to deserialize message".to_string(),
            timestamp: test_timestamp(1704067200),
            instance_id: test_uuid_bytes("instance-error"),
            context: context.clone(),
        };

        assert_eq!(log.level, 3);
        assert!(log.message.contains("Failed"));
        assert_eq!(log.context.len(), 5);
        assert_eq!(
            log.context.get("error_type"),
            Some(&"SerializationError".to_string())
        );
    }

    #[test]
    fn test_stream_processor_log_timestamp_ordering() {
        let log1 = StreamProcessorLog {
            level: 1,
            message: "First log".to_string(),
            timestamp: test_timestamp(1704067100),
            instance_id: test_uuid_bytes("instance-1"),
            context: HashMap::new(),
        };

        let log2 = StreamProcessorLog {
            level: 1,
            message: "Second log".to_string(),
            timestamp: test_timestamp(1704067200),
            instance_id: test_uuid_bytes("instance-1"),
            context: HashMap::new(),
        };

        assert!(log1.timestamp.unwrap().seconds < log2.timestamp.unwrap().seconds);
    }

    // ========================================
    // CreateStreamProcessorData Tests
    // ========================================

    #[test]
    fn test_create_stream_processor_data() {
        let processor_info = StreamProcessorInfo {
            processor_id: test_uuid_bytes("new-processor"),
            processor_name: "new-processor".to_string(),
            description: "New processor".to_string(),
            input_topic: "input".to_string(),
            output_topic: "output".to_string(),
            processor_type: 1,
            processor_config: "{}".to_string(),
            owner_service: "test-service".to_string(),
            parameters: HashMap::new(),
            parallelism: 4,
            state_store: "state".to_string(),
            dependencies: vec![],
            status: 1,
            created_at: test_timestamp(1704067200),
            updated_at: test_timestamp(1704067200),
        };

        let data = CreateStreamProcessorData {
            processor_id: test_uuid_bytes("new-processor"),
            created_at: test_timestamp(1704067200),
            processor_info: Some(processor_info.clone()),
        };

        assert_eq!(data.processor_id.len(), 16);
        assert!(data.created_at.is_some());
        assert!(data.processor_info.is_some());
        assert_eq!(data.processor_info.unwrap().processor_name, "new-processor");
    }

    // ========================================
    // DeleteStreamProcessorData Tests
    // ========================================

    #[test]
    fn test_delete_stream_processor_data_success() {
        let data = DeleteStreamProcessorData {
            success: true,
            deleted_at: test_timestamp(1704067200),
        };

        assert!(data.success);
        assert!(data.deleted_at.is_some());
    }

    #[test]
    fn test_delete_stream_processor_data_failure() {
        let data = DeleteStreamProcessorData {
            success: false,
            deleted_at: None,
        };

        assert!(!data.success);
        assert!(data.deleted_at.is_none());
    }

    // ========================================
    // ListStreamProcessorsData Tests
    // ========================================

    #[test]
    fn test_list_stream_processors_data_empty() {
        let data = ListStreamProcessorsData {
            processors: vec![],
            total_count: 0,
        };

        assert_eq!(data.processors.len(), 0);
        assert_eq!(data.total_count, 0);
    }

    #[test]
    fn test_list_stream_processors_data_multiple() {
        let processor1 = StreamProcessorInfo {
            processor_id: test_uuid_bytes("processor-1"),
            processor_name: "processor-1".to_string(),
            description: "First processor".to_string(),
            input_topic: "input-1".to_string(),
            output_topic: "output-1".to_string(),
            processor_type: 1,
            processor_config: "{}".to_string(),
            owner_service: "service-1".to_string(),
            parameters: HashMap::new(),
            parallelism: 4,
            state_store: "state-1".to_string(),
            dependencies: vec![],
            status: 1,
            created_at: test_timestamp(1704067200),
            updated_at: test_timestamp(1704067200),
        };

        let processor2 = StreamProcessorInfo {
            processor_id: test_uuid_bytes("processor-2"),
            processor_name: "processor-2".to_string(),
            description: "Second processor".to_string(),
            input_topic: "input-2".to_string(),
            output_topic: "output-2".to_string(),
            processor_type: 2,
            processor_config: "{}".to_string(),
            owner_service: "service-2".to_string(),
            parameters: HashMap::new(),
            parallelism: 8,
            state_store: "state-2".to_string(),
            dependencies: vec![],
            status: 1,
            created_at: test_timestamp(1704067200),
            updated_at: test_timestamp(1704067200),
        };

        let data = ListStreamProcessorsData {
            processors: vec![processor1, processor2],
            total_count: 2,
        };

        assert_eq!(data.processors.len(), 2);
        assert_eq!(data.total_count, 2);
        assert_eq!(data.processors[0].processor_name, "processor-1");
        assert_eq!(data.processors[1].processor_name, "processor-2");
    }

    // ========================================
    // GetStreamProcessorStatusData Tests
    // ========================================

    #[test]
    fn test_get_stream_processor_status_data_complete() {
        let processor_info = StreamProcessorInfo {
            processor_id: test_uuid_bytes("status-processor"),
            processor_name: "status-processor".to_string(),
            description: "Processor for status check".to_string(),
            input_topic: "input".to_string(),
            output_topic: "output".to_string(),
            processor_type: 1,
            processor_config: "{}".to_string(),
            owner_service: "test-service".to_string(),
            parameters: HashMap::new(),
            parallelism: 4,
            state_store: "state".to_string(),
            dependencies: vec![],
            status: 1,
            created_at: test_timestamp(1704067200),
            updated_at: test_timestamp(1704067200),
        };

        let status = StreamProcessorStatusInfo {
            status: 1,
            message: "Running".to_string(),
            running_instances: 4,
            total_instances: 4,
            last_heartbeat: test_timestamp(1704067200),
            error_message: "".to_string(),
            running_instances_list: vec![],
        };

        let metrics = StreamProcessorMetrics {
            messages_processed: 1000000,
            messages_failed: 10,
            messages_per_second: 1000.0,
            bytes_per_second: 1048576.0,
            processing_latency_ms: 5.0,
            error_rate: 0.00001,
            state_size_bytes: 10485760,
            last_processed: test_timestamp(1704067200),
        };

        let log = StreamProcessorLog {
            level: 1,
            message: "Processing normally".to_string(),
            timestamp: test_timestamp(1704067200),
            instance_id: test_uuid_bytes("instance-1"),
            context: HashMap::new(),
        };

        let data = GetStreamProcessorStatusData {
            processor_info: Some(processor_info),
            status: Some(status),
            metrics: Some(metrics),
            logs: vec![log],
        };

        assert!(data.processor_info.is_some());
        assert!(data.status.is_some());
        assert!(data.metrics.is_some());
        assert_eq!(data.logs.len(), 1);
    }

    #[test]
    fn test_get_stream_processor_status_data_with_multiple_logs() {
        let logs = vec![
            StreamProcessorLog {
                level: 1,
                message: "Started processing".to_string(),
                timestamp: test_timestamp(1704067100),
                instance_id: test_uuid_bytes("instance-1"),
                context: HashMap::new(),
            },
            StreamProcessorLog {
                level: 2,
                message: "High latency detected".to_string(),
                timestamp: test_timestamp(1704067150),
                instance_id: test_uuid_bytes("instance-1"),
                context: HashMap::new(),
            },
            StreamProcessorLog {
                level: 1,
                message: "Latency normalized".to_string(),
                timestamp: test_timestamp(1704067200),
                instance_id: test_uuid_bytes("instance-1"),
                context: HashMap::new(),
            },
        ];

        let data = GetStreamProcessorStatusData {
            processor_info: None,
            status: None,
            metrics: None,
            logs: logs.clone(),
        };

        assert_eq!(data.logs.len(), 3);
        assert_eq!(data.logs[0].message, "Started processing");
        assert_eq!(data.logs[1].level, 2); // WARN
        assert_eq!(data.logs[2].message, "Latency normalized");
    }

    // ========================================
    // CreateStreamProcessorRequest Validation Tests
    // ========================================

    #[test]
    fn test_create_stream_processor_request_validation() {
        // Valid request
        let valid_request = CreateStreamProcessorRequest {
            correlation_id: test_uuid_bytes("create-corr-1"),
            processor_name: "test-processor".to_string(),
            description: "Test processor".to_string(),
            input_topic: "input-topic".to_string(),
            output_topic: "output-topic".to_string(),
            processor_type: 1,
            processor_config: "{}".to_string(),
            owner_service: "test-service".to_string(),
            parameters: HashMap::new(),
            parallelism: 4,
            state_store: "state".to_string(),
            dependencies: vec![],
            processor_id: test_uuid_bytes("processor-1"),
            user_id: test_uuid_bytes("user-1"),
        };
        assert!(valid_request.validate().is_ok());

        // Invalid: empty processor_name
        let invalid_request = CreateStreamProcessorRequest {
            correlation_id: test_uuid_bytes("create-corr-2"),
            processor_name: "".to_string(),
            description: "Test".to_string(),
            input_topic: "input".to_string(),
            output_topic: "output".to_string(),
            processor_type: 1,
            processor_config: "{}".to_string(),
            owner_service: "test-service".to_string(),
            parameters: HashMap::new(),
            parallelism: 4,
            state_store: "state".to_string(),
            dependencies: vec![],
            processor_id: test_uuid_bytes("processor-2"),
            user_id: test_uuid_bytes("user-2"),
        };
        assert!(invalid_request.validate().is_err());

        // Invalid: empty input_topic
        let invalid_request2 = CreateStreamProcessorRequest {
            correlation_id: test_uuid_bytes("create-corr-3"),
            processor_name: "test-processor".to_string(),
            description: "Test".to_string(),
            input_topic: "".to_string(),
            output_topic: "output".to_string(),
            processor_type: 1,
            processor_config: "{}".to_string(),
            owner_service: "test-service".to_string(),
            parameters: HashMap::new(),
            parallelism: 4,
            state_store: "state".to_string(),
            dependencies: vec![],
            processor_id: test_uuid_bytes("processor-3"),
            user_id: test_uuid_bytes("user-3"),
        };
        assert!(invalid_request2.validate().is_err());

        // Invalid: empty output_topic
        let invalid_request3 = CreateStreamProcessorRequest {
            correlation_id: test_uuid_bytes("create-corr-4"),
            processor_name: "test-processor".to_string(),
            description: "Test".to_string(),
            input_topic: "input".to_string(),
            output_topic: "".to_string(),
            processor_type: 1,
            processor_config: "{}".to_string(),
            owner_service: "test-service".to_string(),
            parameters: HashMap::new(),
            parallelism: 4,
            state_store: "state".to_string(),
            dependencies: vec![],
            processor_id: test_uuid_bytes("processor-4"),
            user_id: test_uuid_bytes("user-4"),
        };
        assert!(invalid_request3.validate().is_err());
    }

    // ========================================
    // DeleteStreamProcessorRequest Validation Tests
    // ========================================

    #[test]
    fn test_delete_stream_processor_request_validation() {
        // Valid request
        let valid_request = DeleteStreamProcessorRequest {
            correlation_id: test_uuid_bytes("delete-corr-1"),
            processor_id: test_uuid_bytes("processor-1"),
            force: false,
            reason: Some("No longer needed".to_string()),
            user_id: test_uuid_bytes("user-1"),
        };
        assert!(valid_request.validate().is_ok());

        // Invalid: empty processor_id
        let invalid_request = DeleteStreamProcessorRequest {
            correlation_id: test_uuid_bytes("delete-corr-2"),
            processor_id: vec![],
            force: false,
            reason: None,
            user_id: test_uuid_bytes("user-2"),
        };
        assert!(invalid_request.validate().is_err());
    }

    // ========================================
    // ListStreamProcessorsRequest Validation Tests
    // ========================================

    #[test]
    fn test_list_stream_processors_request_validation() {
        // Valid request
        let valid_request = ListStreamProcessorsRequest {
            correlation_id: test_uuid_bytes("list-corr-1"),
            pattern: "test-*".to_string(),
            owner_service: Some("test-service".to_string()),
            status: 1,
            include_inactive: false,
        };
        assert!(valid_request.validate().is_ok());

        // Valid: empty pattern (list all)
        let valid_request2 = ListStreamProcessorsRequest {
            correlation_id: test_uuid_bytes("list-corr-2"),
            pattern: "".to_string(),
            owner_service: None,
            status: 0,
            include_inactive: true,
        };
        assert!(valid_request2.validate().is_ok());
    }

    // ========================================
    // GetStreamProcessorStatusRequest Validation Tests
    // ========================================

    #[test]
    fn test_get_stream_processor_status_request_validation() {
        // Valid request
        let valid_request = GetStreamProcessorStatusRequest {
            correlation_id: test_uuid_bytes("status-corr-1"),
            processor_id: test_uuid_bytes("processor-1"),
            include_metrics: true,
            include_logs: true,
        };
        assert!(valid_request.validate().is_ok());

        // Invalid: empty processor_id
        let invalid_request = GetStreamProcessorStatusRequest {
            correlation_id: test_uuid_bytes("status-corr-2"),
            processor_id: vec![],
            include_metrics: false,
            include_logs: false,
        };
        assert!(invalid_request.validate().is_err());
    }
}
