//! Unit tests for EventSourcing business logic
//!
//! Tests business logic validation for event sourcing operations

#[cfg(test)]
mod tests {
    use service_22_kafka_messaging::application::models::event_sourcing::*;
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
    // StoreEventRequest Validation Tests
    // ============================================================================

    #[test]
    fn test_store_event_request_validation_success() {
        let mut metadata = HashMap::new();
        metadata.insert("user_id".to_string(), "user-123".to_string());

        let request = StoreEventRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            aggregate_id: test_uuid_bytes("agg-1"),
            aggregate_type: "Order".to_string(),
            event_type: "OrderCreated".to_string(),
            event_data: b"event_data".to_vec(),
            metadata,
            expected_version: 1,
            causation_id: Some(test_uuid_bytes("cause-1")),
            source_service: Some("service-22".to_string()),
        };

        assert!(request.validate().is_ok());
    }

    #[test]
    fn test_store_event_request_validation_empty_aggregate_id() {
        let request = StoreEventRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            aggregate_id: vec![], // Empty - should fail
            aggregate_type: "Order".to_string(),
            event_type: "OrderCreated".to_string(),
            event_data: b"event_data".to_vec(),
            metadata: HashMap::new(),
            expected_version: 1,
            causation_id: None,
            source_service: None,
        };

        assert!(request.validate().is_err());
    }

    #[test]
    fn test_store_event_request_validation_empty_aggregate_type() {
        let request = StoreEventRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            aggregate_id: test_uuid_bytes("agg-1"),
            aggregate_type: "".to_string(), // Empty - should fail
            event_type: "OrderCreated".to_string(),
            event_data: b"event_data".to_vec(),
            metadata: HashMap::new(),
            expected_version: 1,
            causation_id: None,
            source_service: None,
        };

        assert!(request.validate().is_err());
    }

    #[test]
    fn test_store_event_request_validation_empty_event_type() {
        let request = StoreEventRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            aggregate_id: test_uuid_bytes("agg-1"),
            aggregate_type: "Order".to_string(),
            event_type: "".to_string(), // Empty - should fail
            event_data: b"event_data".to_vec(),
            metadata: HashMap::new(),
            expected_version: 1,
            causation_id: None,
            source_service: None,
        };

        assert!(request.validate().is_err());
    }

    // ============================================================================
    // StoreBatchEventsRequest Validation Tests
    // ============================================================================

    #[test]
    fn test_store_batch_events_request_validation_success() {
        let event = BatchEventData {
            event_type: "OrderCreated".to_string(),
            event_data: b"data".to_vec(),
            metadata: HashMap::new(),
            causation_id: None,
        };

        let request = StoreBatchEventsRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            aggregate_id: test_uuid_bytes("agg-1"),
            aggregate_type: "Order".to_string(),
            events: vec![event],
            expected_version: 1,
            source_service: Some("service-22".to_string()),
        };

        assert!(request.validate().is_ok());
    }

    #[test]
    fn test_store_batch_events_request_validation_empty_events() {
        let request = StoreBatchEventsRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            aggregate_id: test_uuid_bytes("agg-1"),
            aggregate_type: "Order".to_string(),
            events: vec![], // Empty - should fail
            expected_version: 1,
            source_service: None,
        };

        assert!(request.validate().is_err());
    }

    // ============================================================================
    // GetEventsRequest Validation Tests
    // ============================================================================

    #[test]
    fn test_get_events_request_validation_success() {
        let request = GetEventsRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            aggregate_id: test_uuid_bytes("agg-1"),
            aggregate_type: "Order".to_string(),
            from_sequence: 1,
            to_sequence: 10,
            max_count: 100,
        };

        assert!(request.validate().is_ok());
    }

    #[test]
    fn test_get_events_request_validation_negative_from_sequence() {
        let request = GetEventsRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            aggregate_id: test_uuid_bytes("agg-1"),
            aggregate_type: "Order".to_string(),
            from_sequence: -1, // Negative - should fail
            to_sequence: 10,
            max_count: 100,
        };

        assert!(request.validate().is_err());
    }

    #[test]
    fn test_get_events_request_validation_negative_to_sequence() {
        let request = GetEventsRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            aggregate_id: test_uuid_bytes("agg-1"),
            aggregate_type: "Order".to_string(),
            from_sequence: 1,
            to_sequence: -1, // Negative - should fail
            max_count: 100,
        };

        assert!(request.validate().is_err());
    }

    // ============================================================================
    // GetEventsByTypeRequest Validation Tests
    // ============================================================================

    #[test]
    fn test_get_events_by_type_request_validation_success() {
        let request = GetEventsByTypeRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            event_type: "OrderCreated".to_string(),
            from_timestamp: None,
            to_timestamp: None,
            page_size: 50,
            page_token: "".to_string(),
        };

        assert!(request.validate().is_ok());
    }

    #[test]
    fn test_get_events_by_type_request_validation_empty_event_type() {
        let request = GetEventsByTypeRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            event_type: "".to_string(), // Empty - should fail
            from_timestamp: None,
            to_timestamp: None,
            page_size: 50,
            page_token: "".to_string(),
        };

        assert!(request.validate().is_err());
    }

    #[test]
    fn test_get_events_by_type_request_validation_zero_page_size() {
        let request = GetEventsByTypeRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            event_type: "OrderCreated".to_string(),
            from_timestamp: None,
            to_timestamp: None,
            page_size: 0, // Zero - should fail
            page_token: "".to_string(),
        };

        assert!(request.validate().is_err());
    }

    // ============================================================================
    // ReconstructStateRequest Validation Tests
    // ============================================================================

    #[test]
    fn test_reconstruct_state_request_validation_success() {
        let request = ReconstructStateRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            aggregate_id: test_uuid_bytes("agg-1"),
            aggregate_type: "Order".to_string(),
            up_to_sequence: 10,
            use_snapshot: true,
        };

        assert!(request.validate().is_ok());
    }

    #[test]
    fn test_reconstruct_state_request_validation_empty_aggregate_id() {
        let request = ReconstructStateRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            aggregate_id: vec![], // Empty - should fail
            aggregate_type: "Order".to_string(),
            up_to_sequence: 10,
            use_snapshot: true,
        };

        assert!(request.validate().is_err());
    }

    // ============================================================================
    // GetSnapshotRequest Validation Tests
    // ============================================================================

    #[test]
    fn test_get_snapshot_request_validation_success() {
        let request = GetSnapshotRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            aggregate_id: test_uuid_bytes("agg-1"),
            aggregate_type: "Order".to_string(),
        };

        assert!(request.validate().is_ok());
    }

    #[test]
    fn test_get_snapshot_request_validation_empty_aggregate_type() {
        let request = GetSnapshotRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            aggregate_id: test_uuid_bytes("agg-1"),
            aggregate_type: "".to_string(), // Empty - should fail
        };

        assert!(request.validate().is_err());
    }

    // ============================================================================
    // CreateSnapshotRequest Validation Tests
    // ============================================================================

    #[test]
    fn test_create_snapshot_request_validation_success() {
        let request = CreateSnapshotRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            aggregate_id: test_uuid_bytes("agg-1"),
            aggregate_type: "Order".to_string(),
            state_data: b"state".to_vec(),
            version: 10,
            source_service: Some("service-22".to_string()),
        };

        assert!(request.validate().is_ok());
    }

    #[test]
    fn test_create_snapshot_request_validation_empty_state_data() {
        let request = CreateSnapshotRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            aggregate_id: test_uuid_bytes("agg-1"),
            aggregate_type: "Order".to_string(),
            state_data: vec![], // Empty - should fail
            version: 10,
            source_service: None,
        };

        assert!(request.validate().is_err());
    }

    // ============================================================================
    // SubscribeToEventsRequest Validation Tests
    // ============================================================================

    #[test]
    fn test_subscribe_to_events_request_validation_success() {
        let request = SubscribeToEventsRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            aggregate_types: vec!["Order".to_string()],
            event_types: vec!["OrderCreated".to_string()],
            from_global_position: 1000,
            consumer_group: Some("group-1".to_string()),
            consumer_id: test_uuid_bytes("consumer-1"),
        };

        assert!(request.validate().is_ok());
    }

    #[test]
    fn test_subscribe_to_events_request_validation_empty_consumer_id() {
        let request = SubscribeToEventsRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            aggregate_types: vec!["Order".to_string()],
            event_types: vec!["OrderCreated".to_string()],
            from_global_position: 1000,
            consumer_group: None,
            consumer_id: vec![], // Empty - should fail
        };

        assert!(request.validate().is_err());
    }

    #[test]
    fn test_subscribe_to_events_request_validation_negative_position() {
        let request = SubscribeToEventsRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            aggregate_types: vec!["Order".to_string()],
            event_types: vec!["OrderCreated".to_string()],
            from_global_position: -1, // Negative - should fail
            consumer_group: None,
            consumer_id: test_uuid_bytes("consumer-1"),
        };

        assert!(request.validate().is_err());
    }
}
