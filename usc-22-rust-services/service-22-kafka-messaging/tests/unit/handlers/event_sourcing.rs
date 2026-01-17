//! Unit tests for EventSourcingHandler
//!
//! Tests gRPC request/response conversions (Proto ↔ Domain)

use service_22_kafka_messaging::application::models::event_sourcing::models::{
    CreateSnapshotRequest, GetEventsByTypeRequest, GetEventsRequest, GetSnapshotRequest,
    ReconstructStateRequest, StoreBatchEventsRequest, StoreEventRequest, SubscribeToEventsRequest,
};
use service_22_kafka_messaging::usc::kafka::v1::{
    BatchEventData as ProtoBatchEventData, CreateSnapshotRequest as ProtoCreateSnapshotRequest,
    GetEventsByTypeRequest as ProtoGetEventsByTypeRequest,
    GetEventsRequest as ProtoGetEventsRequest, GetSnapshotRequest as ProtoGetSnapshotRequest,
    ReconstructStateRequest as ProtoReconstructStateRequest,
    StoreBatchEventsRequest as ProtoStoreBatchEventsRequest,
    StoreEventRequest as ProtoStoreEventRequest,
    SubscribeToEventsRequest as ProtoSubscribeToEventsRequest,
};
use std::collections::HashMap;

fn test_uuid_bytes(seed: u8) -> Vec<u8> {
    vec![seed; 16]
}

#[test]
fn test_proto_to_domain_store_event_request() {
    let mut metadata = HashMap::new();
    metadata.insert("key1".to_string(), "value1".to_string());

    let proto_request = ProtoStoreEventRequest {
        correlation_id: test_uuid_bytes(1),
        aggregate_id: test_uuid_bytes(2),
        aggregate_type: "Order".to_string(),
        event_type: "OrderCreated".to_string(),
        event_data: vec![1, 2, 3, 4],
        metadata: metadata.clone(),
        expected_version: 5,
        causation_id: Some(test_uuid_bytes(3)),
        source_service: Some("order-service".to_string()),
    };

    let domain_request: StoreEventRequest = proto_request.into();

    assert_eq!(domain_request.aggregate_type, "Order");
    assert_eq!(domain_request.event_type, "OrderCreated");
    assert_eq!(domain_request.event_data, vec![1, 2, 3, 4]);
    assert_eq!(domain_request.expected_version, 5);
    assert_eq!(domain_request.metadata.len(), 1);
}

#[test]
fn test_proto_to_domain_store_event_request_empty_optional() {
    let proto_request = ProtoStoreEventRequest {
        correlation_id: test_uuid_bytes(4),
        aggregate_id: test_uuid_bytes(5),
        aggregate_type: "Order".to_string(),
        event_type: "OrderCreated".to_string(),
        event_data: vec![1, 2, 3],
        metadata: HashMap::new(),
        expected_version: 0,
        causation_id: None,
        source_service: None,
    };

    let domain_request: StoreEventRequest = proto_request.into();

    assert_eq!(domain_request.aggregate_type, "Order");
    assert_eq!(domain_request.expected_version, 0);
}

#[test]
fn test_proto_to_domain_store_batch_events_request() {
    let mut metadata1 = HashMap::new();
    metadata1.insert("key1".to_string(), "value1".to_string());

    let batch_event = ProtoBatchEventData {
        event_type: "OrderUpdated".to_string(),
        event_data: vec![5, 6, 7],
        metadata: metadata1.clone(),
        causation_id: Some(test_uuid_bytes(7)),
    };

    let proto_request = ProtoStoreBatchEventsRequest {
        correlation_id: test_uuid_bytes(8),
        aggregate_id: test_uuid_bytes(9),
        aggregate_type: "Order".to_string(),
        events: vec![batch_event],
        expected_version: 10,
        source_service: Some("order-service".to_string()),
    };

    let domain_request: StoreBatchEventsRequest = proto_request.into();

    assert_eq!(domain_request.aggregate_type, "Order");
    assert_eq!(domain_request.events.len(), 1);
    assert_eq!(domain_request.expected_version, 10);
}

#[test]
fn test_proto_to_domain_get_events_request() {
    let proto_request = ProtoGetEventsRequest {
        correlation_id: test_uuid_bytes(13),
        aggregate_id: test_uuid_bytes(14),
        aggregate_type: "Order".to_string(),
        from_sequence: 0,
        to_sequence: 100,
        max_count: 50,
    };

    let domain_request: GetEventsRequest = proto_request.into();

    assert_eq!(domain_request.aggregate_type, "Order");
    assert_eq!(domain_request.from_sequence, 0);
    assert_eq!(domain_request.to_sequence, 100);
    assert_eq!(domain_request.max_count, 50);
}

#[test]
fn test_proto_to_domain_get_events_by_type_request() {
    let proto_request = ProtoGetEventsByTypeRequest {
        correlation_id: test_uuid_bytes(15),
        event_type: "OrderCreated".to_string(),
        from_timestamp: None,
        to_timestamp: None,
        page_size: 100,
        page_token: "token123".to_string(),
    };

    let domain_request: GetEventsByTypeRequest = proto_request.into();

    assert_eq!(domain_request.event_type, "OrderCreated");
    assert_eq!(domain_request.page_size, 100);
}

#[test]
fn test_proto_to_domain_reconstruct_state_request() {
    let proto_request = ProtoReconstructStateRequest {
        correlation_id: test_uuid_bytes(20),
        aggregate_id: test_uuid_bytes(21),
        aggregate_type: "Order".to_string(),
        up_to_sequence: 50,
        use_snapshot: true,
    };

    let domain_request: ReconstructStateRequest = proto_request.into();

    assert_eq!(domain_request.aggregate_type, "Order");
    assert_eq!(domain_request.up_to_sequence, 50);
    assert!(domain_request.use_snapshot);
}

#[test]
fn test_proto_to_domain_get_snapshot_request() {
    let proto_request = ProtoGetSnapshotRequest {
        correlation_id: test_uuid_bytes(24),
        aggregate_id: test_uuid_bytes(25),
        aggregate_type: "Order".to_string(),
    };

    let domain_request: GetSnapshotRequest = proto_request.into();

    assert_eq!(domain_request.aggregate_type, "Order");
}

#[test]
fn test_proto_to_domain_create_snapshot_request() {
    let proto_request = ProtoCreateSnapshotRequest {
        correlation_id: test_uuid_bytes(30),
        aggregate_id: test_uuid_bytes(31),
        aggregate_type: "Order".to_string(),
        state_data: vec![5, 10, 15],
        version: 20,
        source_service: Some("snapshot-service".to_string()),
    };

    let domain_request: CreateSnapshotRequest = proto_request.into();

    assert_eq!(domain_request.aggregate_type, "Order");
    assert_eq!(domain_request.state_data, vec![5, 10, 15]);
    assert_eq!(domain_request.version, 20);
}

#[test]
fn test_proto_to_domain_subscribe_to_events_request() {
    let proto_request = ProtoSubscribeToEventsRequest {
        correlation_id: test_uuid_bytes(35),
        aggregate_types: vec!["Order".to_string(), "Payment".to_string()],
        event_types: vec!["OrderCreated".to_string()],
        from_global_position: 1000,
        consumer_group: Some("event-processor".to_string()),
        consumer_id: test_uuid_bytes(34),
    };

    let domain_request: SubscribeToEventsRequest = proto_request.into();

    assert_eq!(domain_request.aggregate_types.len(), 2);
    assert_eq!(domain_request.event_types.len(), 1);
    assert_eq!(domain_request.from_global_position, 1000);
}
