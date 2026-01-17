//! Unit tests for EventSourcing proto ↔ domain conversions
//!
//! CRITICAL: All tests written by READING proto GENERATED code first
//! (src/generated/usc.kafka.v1.rs lines 7320-7800)

#[cfg(test)]
mod tests {
    use service_22_kafka_messaging::application::models::event_sourcing::*;
    use service_22_kafka_messaging::generated::usc::kafka::v1 as proto;
    use std::collections::HashMap;

    fn test_uuid() -> Vec<u8> {
        vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]
    }

    // ============================================================================
    // Request Conversions (Proto → Domain)
    // ============================================================================

    #[test]
    fn test_store_event_request_proto_to_domain() {
        let mut metadata = HashMap::new();
        metadata.insert("user_id".to_string(), "user-123".to_string());

        let proto = proto::StoreEventRequest {
            correlation_id: test_uuid(),
            aggregate_id: test_uuid(),
            aggregate_type: "Order".to_string(),
            event_type: "OrderCreated".to_string(),
            event_data: b"event_data".to_vec(),
            metadata: metadata.clone(),
            expected_version: 1,
            causation_id: Some(test_uuid()),
            source_service: Some("service-22".to_string()),
        };

        let domain: StoreEventRequest = proto.into();

        assert_eq!(domain.aggregate_type, "Order");
        assert_eq!(domain.event_type, "OrderCreated");
        assert_eq!(domain.expected_version, 1);
        assert_eq!(domain.metadata, metadata);
    }

    #[test]
    fn test_store_batch_events_request_proto_to_domain() {
        let proto = proto::StoreBatchEventsRequest {
            correlation_id: test_uuid(),
            aggregate_id: test_uuid(),
            aggregate_type: "Order".to_string(),
            events: vec![],
            expected_version: 1,
            source_service: Some("service-22".to_string()),
        };

        let domain: StoreBatchEventsRequest = proto.into();

        assert_eq!(domain.aggregate_type, "Order");
        assert_eq!(domain.expected_version, 1);
        assert_eq!(domain.events.len(), 0);
    }

    #[test]
    fn test_get_events_request_proto_to_domain() {
        let proto = proto::GetEventsRequest {
            correlation_id: test_uuid(),
            aggregate_id: test_uuid(),
            aggregate_type: "Order".to_string(),
            from_sequence: 1,
            to_sequence: 10,
            max_count: 100,
        };

        let domain: GetEventsRequest = proto.into();

        assert_eq!(domain.aggregate_type, "Order");
        assert_eq!(domain.from_sequence, 1);
        assert_eq!(domain.to_sequence, 10);
        assert_eq!(domain.max_count, 100);
    }

    #[test]
    fn test_get_events_by_type_request_proto_to_domain() {
        // READ generated code: NO aggregate_type field!
        // Fields: correlation_id, event_type, from_timestamp, to_timestamp, page_size, page_token
        let proto = proto::GetEventsByTypeRequest {
            correlation_id: test_uuid(),
            event_type: "OrderCreated".to_string(),
            from_timestamp: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
            to_timestamp: Some(prost_types::Timestamp {
                seconds: 1640001000,
                nanos: 0,
            }),
            page_size: 50,
            page_token: "token123".to_string(),
        };

        let domain: GetEventsByTypeRequest = proto.into();

        assert_eq!(domain.event_type, "OrderCreated");
        assert!(domain.from_timestamp.is_some());
        assert!(domain.to_timestamp.is_some());
        assert_eq!(domain.page_size, 50);
        assert_eq!(domain.page_token, "token123");
    }

    #[test]
    fn test_reconstruct_state_request_proto_to_domain() {
        // READ generated code: up_to_sequence, use_snapshot (NOT to_version!)
        let proto = proto::ReconstructStateRequest {
            correlation_id: test_uuid(),
            aggregate_id: test_uuid(),
            aggregate_type: "Order".to_string(),
            up_to_sequence: 10,
            use_snapshot: true,
        };

        let domain: ReconstructStateRequest = proto.into();

        assert_eq!(domain.aggregate_type, "Order");
        assert_eq!(domain.up_to_sequence, 10);
        assert!(domain.use_snapshot);
    }

    #[test]
    fn test_get_snapshot_request_proto_to_domain() {
        // READ generated code: NEEDS aggregate_type field!
        let proto = proto::GetSnapshotRequest {
            correlation_id: test_uuid(),
            aggregate_id: test_uuid(),
            aggregate_type: "Order".to_string(),
        };

        let domain: GetSnapshotRequest = proto.into();

        assert_eq!(domain.correlation_id, test_uuid());
        assert_eq!(domain.aggregate_id, test_uuid());
        assert_eq!(domain.aggregate_type, "Order");
    }

    #[test]
    fn test_create_snapshot_request_proto_to_domain() {
        // READ generated code: NEEDS source_service (Option<String>)!
        let proto = proto::CreateSnapshotRequest {
            correlation_id: test_uuid(),
            aggregate_id: test_uuid(),
            aggregate_type: "Order".to_string(),
            state_data: b"state".to_vec(),
            version: 10,
            source_service: Some("service-22".to_string()),
        };

        let domain: CreateSnapshotRequest = proto.into();

        assert_eq!(domain.aggregate_type, "Order");
        assert_eq!(domain.version, 10);
        assert_eq!(domain.source_service, Some("service-22".to_string()));
    }

    #[test]
    fn test_subscribe_to_events_request_proto_to_domain() {
        // READ generated code: aggregate_types (Vec), event_types (Vec), from_global_position, consumer_group, consumer_id
        // NO aggregate_type, NO from_timestamp!
        let proto = proto::SubscribeToEventsRequest {
            correlation_id: test_uuid(),
            aggregate_types: vec!["Order".to_string(), "Payment".to_string()],
            event_types: vec!["OrderCreated".to_string(), "OrderUpdated".to_string()],
            from_global_position: 1000,
            consumer_group: Some("group-1".to_string()),
            consumer_id: test_uuid(),
        };

        let domain: SubscribeToEventsRequest = proto.into();

        assert_eq!(domain.aggregate_types.len(), 2);
        assert_eq!(domain.event_types.len(), 2);
        assert_eq!(domain.from_global_position, 1000);
        assert_eq!(domain.consumer_group, Some("group-1".to_string()));
    }

    // ============================================================================
    // Request Conversions (Domain → Proto)
    // ============================================================================

    #[test]
    fn test_store_event_request_domain_to_proto() {
        let mut metadata = HashMap::new();
        metadata.insert("user_id".to_string(), "user-123".to_string());

        let domain = StoreEventRequest {
            correlation_id: test_uuid(),
            aggregate_id: test_uuid(),
            aggregate_type: "Order".to_string(),
            event_type: "OrderCreated".to_string(),
            event_data: b"event_data".to_vec(),
            metadata: metadata.clone(),
            expected_version: 1,
            causation_id: Some(test_uuid()),
            source_service: Some("service-22".to_string()),
        };

        let proto: proto::StoreEventRequest = domain.into();

        assert_eq!(proto.aggregate_type, "Order");
        assert_eq!(proto.event_type, "OrderCreated");
        assert_eq!(proto.expected_version, 1);
    }

    // ============================================================================
    // Data Conversions (Proto → Domain)
    // ============================================================================

    #[test]
    fn test_store_event_data_proto_to_domain() {
        // READ generated code: sequence_number, global_position (NOT version!)
        let proto = proto::StoreEventData {
            event_id: test_uuid(),
            sequence_number: 1,
            global_position: 1000,
            stored_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
        };

        let domain: StoreEventData = proto.into();

        assert_eq!(domain.event_id, test_uuid());
        assert_eq!(domain.sequence_number, 1);
        assert_eq!(domain.global_position, 1000);
    }

    #[test]
    fn test_store_batch_events_data_proto_to_domain() {
        // READ generated code: first_sequence_number, last_sequence_number, stored_at (NOT stored_count!)
        let proto = proto::StoreBatchEventsData {
            event_ids: vec![test_uuid(), test_uuid()],
            first_sequence_number: 1,
            last_sequence_number: 2,
            stored_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
        };

        let domain: StoreBatchEventsData = proto.into();

        assert_eq!(domain.event_ids.len(), 2);
        assert_eq!(domain.first_sequence_number, 1);
        assert_eq!(domain.last_sequence_number, 2);
    }

    #[test]
    fn test_get_events_data_proto_to_domain() {
        // READ generated code: NEEDS next_page_token field!
        let proto = proto::GetEventsData {
            events: vec![],
            total_count: 0,
            next_page_token: "".to_string(),
        };

        let domain: GetEventsData = proto.into();

        assert_eq!(domain.events.len(), 0);
        assert_eq!(domain.total_count, 0);
        assert_eq!(domain.next_page_token, "");
    }

    #[test]
    fn test_reconstruct_state_data_proto_to_domain() {
        // READ generated code: NEEDS from_snapshot, last_event_at fields!
        let proto = proto::ReconstructStateData {
            aggregate_id: test_uuid(),
            aggregate_type: "Order".to_string(),
            state_data: b"state".to_vec(),
            current_version: 10,
            events_applied: 10,
            last_event_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
            from_snapshot: true,
        };

        let domain: ReconstructStateData = proto.into();

        assert_eq!(domain.aggregate_type, "Order");
        assert_eq!(domain.current_version, 10);
        assert_eq!(domain.events_applied, 10);
        assert!(domain.from_snapshot);
    }

    #[test]
    fn test_get_snapshot_data_proto_to_domain() {
        let proto = proto::GetSnapshotData {
            found: true,
            snapshot: None,
        };

        let domain: GetSnapshotData = proto.into();

        assert!(domain.found);
        assert!(domain.snapshot.is_none());
    }

    #[test]
    fn test_create_snapshot_data_proto_to_domain() {
        // READ generated code: snapshot_id, created_at (NO version!)
        let proto = proto::CreateSnapshotData {
            snapshot_id: test_uuid(),
            created_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
        };

        let domain: CreateSnapshotData = proto.into();

        assert_eq!(domain.snapshot_id, test_uuid());
        assert!(domain.created_at.is_some());
    }

    // ============================================================================
    // Entity Conversions (Bidirectional)
    // ============================================================================

    #[test]
    fn test_stored_event_bidirectional() {
        let mut metadata = HashMap::new();
        metadata.insert("user_id".to_string(), "user-123".to_string());

        // READ generated code: sequence_number, global_position, created_at (NOT version, NOT timestamp!)
        let proto = proto::StoredEvent {
            event_id: test_uuid(),
            aggregate_id: test_uuid(),
            aggregate_type: "Order".to_string(),
            event_type: "OrderCreated".to_string(),
            event_data: b"event_data".to_vec(),
            metadata: metadata.clone(),
            sequence_number: 1,
            global_position: 1000,
            correlation_id: test_uuid(),
            causation_id: Some(test_uuid()),
            source_service: Some("service-22".to_string()),
            created_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
        };

        let domain: StoredEvent = proto.clone().into();
        let back_to_proto: proto::StoredEvent = domain.into();

        assert_eq!(back_to_proto.aggregate_type, proto.aggregate_type);
        assert_eq!(back_to_proto.event_type, proto.event_type);
        assert_eq!(back_to_proto.sequence_number, proto.sequence_number);
        assert_eq!(back_to_proto.global_position, proto.global_position);
    }

    #[test]
    fn test_aggregate_snapshot_bidirectional() {
        // READ generated code: NEEDS source_service field!
        let proto = proto::AggregateSnapshot {
            snapshot_id: test_uuid(),
            aggregate_id: test_uuid(),
            aggregate_type: "Order".to_string(),
            state_data: b"state".to_vec(),
            version: 10,
            created_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
            source_service: Some("service-22".to_string()),
        };

        let domain: AggregateSnapshot = proto.clone().into();
        let back_to_proto: proto::AggregateSnapshot = domain.into();

        assert_eq!(back_to_proto.aggregate_type, proto.aggregate_type);
        assert_eq!(back_to_proto.version, proto.version);
    }

    #[test]
    fn test_batch_event_data_bidirectional() {
        let mut metadata = HashMap::new();
        metadata.insert("key".to_string(), "value".to_string());

        // READ generated code: NEEDS causation_id field!
        let proto = proto::BatchEventData {
            event_type: "OrderCreated".to_string(),
            event_data: b"data".to_vec(),
            metadata: metadata.clone(),
            causation_id: Some(test_uuid()),
        };

        let domain: BatchEventData = proto.clone().into();
        let back_to_proto: proto::BatchEventData = domain.into();

        assert_eq!(back_to_proto.event_type, proto.event_type);
        assert_eq!(back_to_proto.metadata, metadata);
    }

    #[test]
    fn test_event_notification_bidirectional() {
        // READ generated code: event (Option<StoredEvent>), global_position, received_at
        // NO direct event_id, aggregate_id, etc. fields!
        let stored_event = proto::StoredEvent {
            event_id: test_uuid(),
            aggregate_id: test_uuid(),
            aggregate_type: "Order".to_string(),
            event_type: "OrderCreated".to_string(),
            event_data: b"data".to_vec(),
            metadata: HashMap::new(),
            sequence_number: 1,
            global_position: 1000,
            correlation_id: test_uuid(),
            causation_id: None,
            source_service: Some("service-22".to_string()),
            created_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
        };

        let proto = proto::EventNotification {
            event: Some(stored_event),
            global_position: 1000,
            received_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
        };

        let domain: EventNotification = proto.clone().into();
        let back_to_proto: proto::EventNotification = domain.into();

        assert_eq!(back_to_proto.global_position, proto.global_position);
        assert!(back_to_proto.event.is_some());
    }

    // ============================================================================
    // Storage Conversions (Bidirectional)
    // ============================================================================

    #[test]
    fn test_stored_event_storage_bidirectional() {
        // READ generated code: metadata_blob (NOT metadata!), sequence_number, global_position, created_at
        let proto = proto::StoredEventStorage {
            event_id: test_uuid(),
            aggregate_id: test_uuid(),
            aggregate_type: "Order".to_string(),
            event_type: "OrderCreated".to_string(),
            event_data: b"event_data".to_vec(),
            metadata_blob: b"metadata".to_vec(),
            sequence_number: 1,
            global_position: 1000,
            correlation_id: test_uuid(),
            causation_id: Some(test_uuid()),
            source_service: Some("service-22".to_string()),
            created_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
        };

        let domain: StoredEventStorage = proto.clone().into();
        let back_to_proto: proto::StoredEventStorage = domain.into();

        assert_eq!(back_to_proto.aggregate_type, proto.aggregate_type);
        assert_eq!(back_to_proto.event_type, proto.event_type);
        assert_eq!(back_to_proto.sequence_number, proto.sequence_number);
        assert_eq!(back_to_proto.global_position, proto.global_position);
    }

    #[test]
    fn test_aggregate_snapshot_storage_bidirectional() {
        // READ generated code: NEEDS source_service field!
        let proto = proto::AggregateSnapshotStorage {
            snapshot_id: test_uuid(),
            aggregate_id: test_uuid(),
            aggregate_type: "Order".to_string(),
            state_data: b"state".to_vec(),
            version: 10,
            created_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
            source_service: Some("service-22".to_string()),
        };

        let domain: AggregateSnapshotStorage = proto.clone().into();
        let back_to_proto: proto::AggregateSnapshotStorage = domain.into();

        assert_eq!(back_to_proto.aggregate_type, proto.aggregate_type);
        assert_eq!(back_to_proto.version, proto.version);
    }
}
