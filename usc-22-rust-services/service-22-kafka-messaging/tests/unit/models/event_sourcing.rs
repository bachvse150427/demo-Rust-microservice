//! Unit tests for Event Sourcing domain models
//!
//! Tests structure and edge cases for Data types and core types
//! Note: Request types don't exist in domain models (per YAGNI)

#[cfg(test)]
mod tests {
    use prost_types::Timestamp;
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

    /// Helper to create test timestamp
    fn test_timestamp(seconds: i64) -> Option<Timestamp> {
        Some(Timestamp { seconds, nanos: 0 })
    }

    // ========================================
    // StoreEventData Tests
    // ========================================

    #[test]
    fn test_store_event_data_creation() {
        let data = StoreEventData {
            event_id: test_uuid_bytes("event-1"),
            sequence_number: 1,
            global_position: 100,
            stored_at: test_timestamp(1704067200),
        };

        assert_eq!(data.event_id.len(), 16);
        assert_eq!(data.sequence_number, 1);
        assert_eq!(data.global_position, 100);
        assert!(data.stored_at.is_some());
    }

    // ========================================
    // StoreBatchEventsData Tests
    // ========================================

    #[test]
    fn test_store_batch_events_data_creation() {
        let data = StoreBatchEventsData {
            event_ids: vec![
                test_uuid_bytes("event-1"),
                test_uuid_bytes("event-2"),
                test_uuid_bytes("event-3"),
            ],
            first_sequence_number: 1,
            last_sequence_number: 3,
            stored_at: test_timestamp(1704067200),
        };

        assert_eq!(data.event_ids.len(), 3);
        assert_eq!(data.first_sequence_number, 1);
        assert_eq!(data.last_sequence_number, 3);
        assert!(data.stored_at.is_some());
    }

    // ========================================
    // GetEventsData Tests
    // ========================================

    #[test]
    fn test_get_events_data_empty() {
        let data = GetEventsData {
            events: vec![],
            total_count: 0,
            next_page_token: "".to_string(),
        };

        assert_eq!(data.events.len(), 0);
        assert_eq!(data.total_count, 0);
        assert!(data.next_page_token.is_empty());
    }

    #[test]
    fn test_get_events_data_with_events() {
        let event = StoredEvent {
            event_id: test_uuid_bytes("event-1"),
            aggregate_id: test_uuid_bytes("aggregate-1"),
            aggregate_type: "User".to_string(),
            event_type: "UserCreated".to_string(),
            event_data: vec![1, 2, 3],
            metadata: HashMap::new(),
            sequence_number: 1,
            global_position: 100,
            correlation_id: test_uuid_bytes("corr-1"),
            causation_id: None,
            source_service: Some("auth-service".to_string()),
            created_at: test_timestamp(1704067200),
        };

        let data = GetEventsData {
            events: vec![event],
            total_count: 1,
            next_page_token: "token-123".to_string(),
        };

        assert_eq!(data.events.len(), 1);
        assert_eq!(data.total_count, 1);
        assert_eq!(data.next_page_token, "token-123");
    }

    // ========================================
    // ReconstructStateData Tests
    // ========================================

    #[test]
    fn test_reconstruct_state_data_from_events() {
        let data = ReconstructStateData {
            aggregate_id: test_uuid_bytes("aggregate-1"),
            aggregate_type: "User".to_string(),
            state_data: vec![1, 2, 3, 4, 5],
            current_version: 10,
            events_applied: 10,
            last_event_at: test_timestamp(1704067200),
            from_snapshot: false,
        };

        assert_eq!(data.aggregate_id.len(), 16);
        assert_eq!(data.aggregate_type, "User");
        assert_eq!(data.current_version, 10);
        assert_eq!(data.events_applied, 10);
        assert!(!data.from_snapshot);
    }

    #[test]
    fn test_reconstruct_state_data_from_snapshot() {
        let data = ReconstructStateData {
            aggregate_id: test_uuid_bytes("aggregate-1"),
            aggregate_type: "User".to_string(),
            state_data: vec![1, 2, 3, 4, 5],
            current_version: 10,
            events_applied: 2, // Only 2 events after snapshot
            last_event_at: test_timestamp(1704067200),
            from_snapshot: true,
        };

        assert!(data.from_snapshot);
        assert_eq!(data.events_applied, 2);
    }

    // ========================================
    // GetSnapshotData Tests
    // ========================================

    #[test]
    fn test_get_snapshot_data_found() {
        let snapshot = AggregateSnapshot {
            snapshot_id: test_uuid_bytes("snapshot-1"),
            aggregate_id: test_uuid_bytes("aggregate-1"),
            aggregate_type: "User".to_string(),
            state_data: vec![1, 2, 3],
            version: 10,
            created_at: test_timestamp(1704067200),
            source_service: Some("event-service".to_string()),
        };

        let data = GetSnapshotData {
            found: true,
            snapshot: Some(snapshot),
        };

        assert!(data.found);
        assert!(data.snapshot.is_some());
    }

    #[test]
    fn test_get_snapshot_data_not_found() {
        let data = GetSnapshotData {
            found: false,
            snapshot: None,
        };

        assert!(!data.found);
        assert!(data.snapshot.is_none());
    }

    // ========================================
    // CreateSnapshotData Tests
    // ========================================

    #[test]
    fn test_create_snapshot_data_creation() {
        let data = CreateSnapshotData {
            snapshot_id: test_uuid_bytes("snapshot-1"),
            created_at: test_timestamp(1704067200),
        };

        assert_eq!(data.snapshot_id.len(), 16);
        assert!(data.created_at.is_some());
    }

    // ========================================
    // StoredEvent Tests
    // ========================================

    #[test]
    fn test_stored_event_creation() {
        let mut metadata = HashMap::new();
        metadata.insert("user_agent".to_string(), "Mozilla/5.0".to_string());
        metadata.insert("ip_address".to_string(), "192.168.1.1".to_string());

        let event = StoredEvent {
            event_id: test_uuid_bytes("event-1"),
            aggregate_id: test_uuid_bytes("user-123"),
            aggregate_type: "User".to_string(),
            event_type: "UserCreated".to_string(),
            event_data: vec![1, 2, 3, 4, 5],
            metadata: metadata.clone(),
            sequence_number: 1,
            global_position: 100,
            correlation_id: test_uuid_bytes("corr-1"),
            causation_id: Some(test_uuid_bytes("cause-1")),
            source_service: Some("auth-service".to_string()),
            created_at: test_timestamp(1704067200),
        };

        assert_eq!(event.event_id.len(), 16);
        assert_eq!(event.aggregate_type, "User");
        assert_eq!(event.event_type, "UserCreated");
        assert_eq!(event.sequence_number, 1);
        assert_eq!(event.global_position, 100);
        assert_eq!(event.metadata.len(), 2);
        assert!(event.causation_id.is_some());
    }

    #[test]
    fn test_stored_event_sequence_ordering() {
        let event1 = StoredEvent {
            event_id: test_uuid_bytes("event-1"),
            aggregate_id: test_uuid_bytes("user-123"),
            aggregate_type: "User".to_string(),
            event_type: "UserCreated".to_string(),
            event_data: vec![1, 2, 3],
            metadata: HashMap::new(),
            sequence_number: 1,
            global_position: 100,
            correlation_id: test_uuid_bytes("corr-1"),
            causation_id: None,
            source_service: None,
            created_at: test_timestamp(1704067100),
        };

        let event2 = StoredEvent {
            event_id: test_uuid_bytes("event-2"),
            aggregate_id: test_uuid_bytes("user-123"),
            aggregate_type: "User".to_string(),
            event_type: "UserUpdated".to_string(),
            event_data: vec![4, 5, 6],
            metadata: HashMap::new(),
            sequence_number: 2,
            global_position: 101,
            correlation_id: test_uuid_bytes("corr-2"),
            causation_id: Some(test_uuid_bytes("event-1")),
            source_service: None,
            created_at: test_timestamp(1704067200),
        };

        assert!(event1.sequence_number < event2.sequence_number);
        assert!(event1.global_position < event2.global_position);
        assert!(event1.created_at.unwrap().seconds < event2.created_at.unwrap().seconds);
    }

    // ========================================
    // AggregateSnapshot Tests
    // ========================================

    #[test]
    fn test_aggregate_snapshot_creation() {
        let snapshot = AggregateSnapshot {
            snapshot_id: test_uuid_bytes("snapshot-1"),
            aggregate_id: test_uuid_bytes("user-123"),
            aggregate_type: "User".to_string(),
            state_data: vec![1, 2, 3, 4, 5],
            version: 10,
            created_at: test_timestamp(1704067200),
            source_service: Some("event-service".to_string()),
        };

        assert_eq!(snapshot.snapshot_id.len(), 16);
        assert_eq!(snapshot.aggregate_id.len(), 16);
        assert_eq!(snapshot.aggregate_type, "User");
        assert_eq!(snapshot.version, 10);
        assert!(!snapshot.state_data.is_empty());
    }

    #[test]
    fn test_aggregate_snapshot_version_progression() {
        let snapshot_v1 = AggregateSnapshot {
            snapshot_id: test_uuid_bytes("snapshot-1"),
            aggregate_id: test_uuid_bytes("user-123"),
            aggregate_type: "User".to_string(),
            state_data: vec![1, 2, 3],
            version: 5,
            created_at: test_timestamp(1704067100),
            source_service: Some("event-service".to_string()),
        };

        let snapshot_v2 = AggregateSnapshot {
            snapshot_id: test_uuid_bytes("snapshot-2"),
            aggregate_id: test_uuid_bytes("user-123"),
            aggregate_type: "User".to_string(),
            state_data: vec![1, 2, 3, 4, 5],
            version: 10,
            created_at: test_timestamp(1704067200),
            source_service: Some("event-service".to_string()),
        };

        assert!(snapshot_v1.version < snapshot_v2.version);
        assert!(snapshot_v1.created_at.unwrap().seconds < snapshot_v2.created_at.unwrap().seconds);
    }

    // ========================================
    // BatchEventData Tests
    // ========================================

    #[test]
    fn test_batch_event_data_creation() {
        let mut metadata = HashMap::new();
        metadata.insert("batch_id".to_string(), "batch-123".to_string());

        let batch_event = BatchEventData {
            event_type: "UserCreated".to_string(),
            event_data: vec![1, 2, 3],
            metadata: metadata.clone(),
            causation_id: Some(test_uuid_bytes("cause-1")),
        };

        assert_eq!(batch_event.event_type, "UserCreated");
        assert_eq!(batch_event.event_data.len(), 3);
        assert_eq!(batch_event.metadata.len(), 1);
        assert!(batch_event.causation_id.is_some());
    }

    // ========================================
    // EventNotification Tests
    // ========================================

    #[test]
    fn test_event_notification_creation() {
        let event = StoredEvent {
            event_id: test_uuid_bytes("event-1"),
            aggregate_id: test_uuid_bytes("user-123"),
            aggregate_type: "User".to_string(),
            event_type: "UserCreated".to_string(),
            event_data: vec![1, 2, 3],
            metadata: HashMap::new(),
            sequence_number: 1,
            global_position: 100,
            correlation_id: test_uuid_bytes("corr-1"),
            causation_id: None,
            source_service: None,
            created_at: test_timestamp(1704067200),
        };

        let notification = EventNotification {
            event: Some(event),
            global_position: 100,
            received_at: test_timestamp(1704067200),
        };

        assert!(notification.event.is_some());
        assert_eq!(notification.global_position, 100);
        assert!(notification.received_at.is_some());
    }

    // ========================================
    // StoredEventStorage Tests
    // ========================================

    #[test]
    fn test_stored_event_storage_creation() {
        let storage = StoredEventStorage {
            event_id: test_uuid_bytes("event-1"),
            aggregate_id: test_uuid_bytes("user-123"),
            aggregate_type: "User".to_string(),
            event_type: "UserCreated".to_string(),
            event_data: vec![1, 2, 3],
            metadata_blob: vec![4, 5, 6], // Serialized HashMap
            sequence_number: 1,
            global_position: 100,
            correlation_id: test_uuid_bytes("corr-1"),
            causation_id: Some(test_uuid_bytes("cause-1")),
            source_service: Some("auth-service".to_string()),
            created_at: test_timestamp(1704067200),
        };

        assert_eq!(storage.event_id.len(), 16);
        assert_eq!(storage.aggregate_type, "User");
        assert!(!storage.metadata_blob.is_empty());
    }

    // ========================================
    // AggregateSnapshotStorage Tests
    // ========================================

    #[test]
    fn test_aggregate_snapshot_storage_creation() {
        let storage = AggregateSnapshotStorage {
            snapshot_id: test_uuid_bytes("snapshot-1"),
            aggregate_id: test_uuid_bytes("user-123"),
            aggregate_type: "User".to_string(),
            state_data: vec![1, 2, 3, 4, 5],
            version: 10,
            created_at: test_timestamp(1704067200),
            source_service: Some("event-service".to_string()),
        };

        assert_eq!(storage.snapshot_id.len(), 16);
        assert_eq!(storage.aggregate_id.len(), 16);
        assert_eq!(storage.version, 10);
        assert!(!storage.state_data.is_empty());
    }

    // ========================================
    // StoreEventRequest Validation Tests
    // ========================================

    #[test]
    fn test_store_event_request_validation() {
        // Valid request
        let valid_request = StoreEventRequest {
            correlation_id: test_uuid_bytes("store-corr-1"),
            aggregate_id: test_uuid_bytes("aggregate-1"),
            aggregate_type: "User".to_string(),
            event_type: "UserCreated".to_string(),
            event_data: vec![1, 2, 3],
            metadata: HashMap::new(),
            expected_version: 0,
            causation_id: None,
            source_service: Some("auth-service".to_string()),
        };
        assert!(valid_request.validate().is_ok());

        // Invalid: empty aggregate_id
        let invalid_request = StoreEventRequest {
            correlation_id: test_uuid_bytes("store-corr-2"),
            aggregate_id: vec![],
            aggregate_type: "User".to_string(),
            event_type: "UserCreated".to_string(),
            event_data: vec![1, 2, 3],
            metadata: HashMap::new(),
            expected_version: 0,
            causation_id: None,
            source_service: None,
        };
        assert!(invalid_request.validate().is_err());

        // Invalid: empty aggregate_type
        let invalid_request2 = StoreEventRequest {
            correlation_id: test_uuid_bytes("store-corr-3"),
            aggregate_id: test_uuid_bytes("aggregate-2"),
            aggregate_type: "".to_string(),
            event_type: "UserCreated".to_string(),
            event_data: vec![1, 2, 3],
            metadata: HashMap::new(),
            expected_version: 0,
            causation_id: None,
            source_service: None,
        };
        assert!(invalid_request2.validate().is_err());

        // Invalid: empty event_type
        let invalid_request3 = StoreEventRequest {
            correlation_id: test_uuid_bytes("store-corr-4"),
            aggregate_id: test_uuid_bytes("aggregate-3"),
            aggregate_type: "User".to_string(),
            event_type: "".to_string(),
            event_data: vec![1, 2, 3],
            metadata: HashMap::new(),
            expected_version: 0,
            causation_id: None,
            source_service: None,
        };
        assert!(invalid_request3.validate().is_err());
    }

    // ========================================
    // StoreBatchEventsRequest Validation Tests
    // ========================================

    #[test]
    fn test_store_batch_events_request_validation() {
        let batch_event = BatchEventData {
            event_type: "UserCreated".to_string(),
            event_data: vec![1, 2, 3],
            metadata: HashMap::new(),
            causation_id: None,
        };

        // Valid request
        let valid_request = StoreBatchEventsRequest {
            correlation_id: test_uuid_bytes("batch-corr-1"),
            aggregate_id: test_uuid_bytes("aggregate-1"),
            aggregate_type: "User".to_string(),
            events: vec![batch_event.clone()],
            expected_version: 0,
            source_service: Some("auth-service".to_string()),
        };
        assert!(valid_request.validate().is_ok());

        // Invalid: empty aggregate_id
        let invalid_request = StoreBatchEventsRequest {
            correlation_id: test_uuid_bytes("batch-corr-2"),
            aggregate_id: vec![],
            aggregate_type: "User".to_string(),
            events: vec![batch_event.clone()],
            expected_version: 0,
            source_service: None,
        };
        assert!(invalid_request.validate().is_err());

        // Invalid: empty aggregate_type
        let invalid_request2 = StoreBatchEventsRequest {
            correlation_id: test_uuid_bytes("batch-corr-3"),
            aggregate_id: test_uuid_bytes("aggregate-2"),
            aggregate_type: "".to_string(),
            events: vec![batch_event.clone()],
            expected_version: 0,
            source_service: None,
        };
        assert!(invalid_request2.validate().is_err());

        // Invalid: empty events
        let invalid_request3 = StoreBatchEventsRequest {
            correlation_id: test_uuid_bytes("batch-corr-4"),
            aggregate_id: test_uuid_bytes("aggregate-3"),
            aggregate_type: "User".to_string(),
            events: vec![],
            expected_version: 0,
            source_service: None,
        };
        assert!(invalid_request3.validate().is_err());
    }

    // ========================================
    // GetEventsRequest Validation Tests
    // ========================================

    #[test]
    fn test_get_events_request_validation() {
        // Valid request
        let valid_request = GetEventsRequest {
            correlation_id: test_uuid_bytes("get-corr-1"),
            aggregate_id: test_uuid_bytes("aggregate-1"),
            aggregate_type: "User".to_string(),
            from_sequence: 0,
            to_sequence: 10,
            max_count: 100,
        };
        assert!(valid_request.validate().is_ok());

        // Invalid: empty aggregate_id
        let invalid_request = GetEventsRequest {
            correlation_id: test_uuid_bytes("get-corr-2"),
            aggregate_id: vec![],
            aggregate_type: "User".to_string(),
            from_sequence: 0,
            to_sequence: 10,
            max_count: 100,
        };
        assert!(invalid_request.validate().is_err());

        // Invalid: empty aggregate_type
        let invalid_request2 = GetEventsRequest {
            correlation_id: test_uuid_bytes("get-corr-3"),
            aggregate_id: test_uuid_bytes("aggregate-2"),
            aggregate_type: "".to_string(),
            from_sequence: 0,
            to_sequence: 10,
            max_count: 100,
        };
        assert!(invalid_request2.validate().is_err());

        // Invalid: negative from_sequence
        let invalid_request3 = GetEventsRequest {
            correlation_id: test_uuid_bytes("get-corr-4"),
            aggregate_id: test_uuid_bytes("aggregate-3"),
            aggregate_type: "User".to_string(),
            from_sequence: -1,
            to_sequence: 10,
            max_count: 100,
        };
        assert!(invalid_request3.validate().is_err());

        // Invalid: negative to_sequence
        let invalid_request4 = GetEventsRequest {
            correlation_id: test_uuid_bytes("get-corr-5"),
            aggregate_id: test_uuid_bytes("aggregate-4"),
            aggregate_type: "User".to_string(),
            from_sequence: 0,
            to_sequence: -1,
            max_count: 100,
        };
        assert!(invalid_request4.validate().is_err());
    }

    // ========================================
    // GetEventsByTypeRequest Validation Tests
    // ========================================

    #[test]
    fn test_get_events_by_type_request_validation() {
        // Valid request
        let valid_request = GetEventsByTypeRequest {
            correlation_id: test_uuid_bytes("type-corr-1"),
            event_type: "UserCreated".to_string(),
            from_timestamp: None,
            to_timestamp: None,
            page_size: 100,
            page_token: "".to_string(),
        };
        assert!(valid_request.validate().is_ok());

        // Invalid: empty event_type
        let invalid_request = GetEventsByTypeRequest {
            correlation_id: test_uuid_bytes("type-corr-2"),
            event_type: "".to_string(),
            from_timestamp: None,
            to_timestamp: None,
            page_size: 100,
            page_token: "".to_string(),
        };
        assert!(invalid_request.validate().is_err());

        // Invalid: page_size <= 0
        let invalid_request2 = GetEventsByTypeRequest {
            correlation_id: test_uuid_bytes("type-corr-3"),
            event_type: "UserCreated".to_string(),
            from_timestamp: None,
            to_timestamp: None,
            page_size: 0,
            page_token: "".to_string(),
        };
        assert!(invalid_request2.validate().is_err());
    }

    // ========================================
    // ReconstructStateRequest Validation Tests
    // ========================================

    #[test]
    fn test_reconstruct_state_request_validation() {
        // Valid request
        let valid_request = ReconstructStateRequest {
            correlation_id: test_uuid_bytes("reconstruct-corr-1"),
            aggregate_id: test_uuid_bytes("aggregate-1"),
            aggregate_type: "User".to_string(),
            up_to_sequence: 10,
            use_snapshot: true,
        };
        assert!(valid_request.validate().is_ok());

        // Invalid: empty aggregate_id
        let invalid_request = ReconstructStateRequest {
            correlation_id: test_uuid_bytes("reconstruct-corr-2"),
            aggregate_id: vec![],
            aggregate_type: "User".to_string(),
            up_to_sequence: 10,
            use_snapshot: false,
        };
        assert!(invalid_request.validate().is_err());

        // Invalid: empty aggregate_type
        let invalid_request2 = ReconstructStateRequest {
            correlation_id: test_uuid_bytes("reconstruct-corr-3"),
            aggregate_id: test_uuid_bytes("aggregate-2"),
            aggregate_type: "".to_string(),
            up_to_sequence: 10,
            use_snapshot: false,
        };
        assert!(invalid_request2.validate().is_err());
    }

    // ========================================
    // GetSnapshotRequest Validation Tests
    // ========================================

    #[test]
    fn test_get_snapshot_request_validation() {
        // Valid request
        let valid_request = GetSnapshotRequest {
            correlation_id: test_uuid_bytes("snapshot-corr-1"),
            aggregate_id: test_uuid_bytes("aggregate-1"),
            aggregate_type: "User".to_string(),
        };
        assert!(valid_request.validate().is_ok());

        // Invalid: empty aggregate_id
        let invalid_request = GetSnapshotRequest {
            correlation_id: test_uuid_bytes("snapshot-corr-2"),
            aggregate_id: vec![],
            aggregate_type: "User".to_string(),
        };
        assert!(invalid_request.validate().is_err());

        // Invalid: empty aggregate_type
        let invalid_request2 = GetSnapshotRequest {
            correlation_id: test_uuid_bytes("snapshot-corr-3"),
            aggregate_id: test_uuid_bytes("aggregate-2"),
            aggregate_type: "".to_string(),
        };
        assert!(invalid_request2.validate().is_err());
    }

    // ========================================
    // CreateSnapshotRequest Validation Tests
    // ========================================

    #[test]
    fn test_create_snapshot_request_validation() {
        // Valid request
        let valid_request = CreateSnapshotRequest {
            correlation_id: test_uuid_bytes("create-snap-corr-1"),
            aggregate_id: test_uuid_bytes("aggregate-1"),
            aggregate_type: "User".to_string(),
            state_data: vec![1, 2, 3],
            version: 10,
            source_service: Some("event-service".to_string()),
        };
        assert!(valid_request.validate().is_ok());

        // Invalid: empty aggregate_id
        let invalid_request = CreateSnapshotRequest {
            correlation_id: test_uuid_bytes("create-snap-corr-2"),
            aggregate_id: vec![],
            aggregate_type: "User".to_string(),
            state_data: vec![1, 2, 3],
            version: 10,
            source_service: None,
        };
        assert!(invalid_request.validate().is_err());

        // Invalid: empty aggregate_type
        let invalid_request2 = CreateSnapshotRequest {
            correlation_id: test_uuid_bytes("create-snap-corr-3"),
            aggregate_id: test_uuid_bytes("aggregate-2"),
            aggregate_type: "".to_string(),
            state_data: vec![1, 2, 3],
            version: 10,
            source_service: None,
        };
        assert!(invalid_request2.validate().is_err());

        // Invalid: empty state_data
        let invalid_request3 = CreateSnapshotRequest {
            correlation_id: test_uuid_bytes("create-snap-corr-4"),
            aggregate_id: test_uuid_bytes("aggregate-3"),
            aggregate_type: "User".to_string(),
            state_data: vec![],
            version: 10,
            source_service: None,
        };
        assert!(invalid_request3.validate().is_err());
    }

    // ========================================
    // SubscribeToEventsRequest Validation Tests
    // ========================================

    #[test]
    fn test_subscribe_to_events_request_validation() {
        // Valid request
        let valid_request = SubscribeToEventsRequest {
            correlation_id: test_uuid_bytes("subscribe-corr-1"),
            aggregate_types: vec!["User".to_string(), "Order".to_string()],
            event_types: vec!["UserCreated".to_string()],
            from_global_position: 0,
            consumer_group: Some("event-processor".to_string()),
            consumer_id: test_uuid_bytes("consumer-1"),
        };
        assert!(valid_request.validate().is_ok());

        // Invalid: empty consumer_id
        let invalid_request = SubscribeToEventsRequest {
            correlation_id: test_uuid_bytes("subscribe-corr-2"),
            aggregate_types: vec!["User".to_string()],
            event_types: vec![],
            from_global_position: 0,
            consumer_group: None,
            consumer_id: vec![],
        };
        assert!(invalid_request.validate().is_err());

        // Invalid: negative from_global_position
        let invalid_request2 = SubscribeToEventsRequest {
            correlation_id: test_uuid_bytes("subscribe-corr-3"),
            aggregate_types: vec!["User".to_string()],
            event_types: vec![],
            from_global_position: -1,
            consumer_group: None,
            consumer_id: test_uuid_bytes("consumer-2"),
        };
        assert!(invalid_request2.validate().is_err());
    }
}
