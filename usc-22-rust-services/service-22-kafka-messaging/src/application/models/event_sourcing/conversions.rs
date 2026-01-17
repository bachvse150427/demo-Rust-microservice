// Event Sourcing Proto ↔ Domain Conversions
// Direct assignment ONLY - NO logic (00-CORE.md)

use super::models::*;
use crate::generated::usc::kafka::v1 as proto;

// ============================================================================
// Request Types - Proto → Domain
// ============================================================================

impl From<proto::StoreEventRequest> for StoreEventRequest {
    fn from(proto: proto::StoreEventRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            aggregate_id: proto.aggregate_id,
            aggregate_type: proto.aggregate_type,
            event_type: proto.event_type,
            event_data: proto.event_data,
            metadata: proto.metadata,
            expected_version: proto.expected_version,
            causation_id: proto.causation_id,
            source_service: proto.source_service,
        }
    }
}

impl From<proto::StoreBatchEventsRequest> for StoreBatchEventsRequest {
    fn from(proto: proto::StoreBatchEventsRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            aggregate_id: proto.aggregate_id,
            aggregate_type: proto.aggregate_type,
            events: proto.events.into_iter().map(|e| e.into()).collect(),
            expected_version: proto.expected_version,
            source_service: proto.source_service,
        }
    }
}

impl From<proto::GetEventsRequest> for GetEventsRequest {
    fn from(proto: proto::GetEventsRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            aggregate_id: proto.aggregate_id,
            aggregate_type: proto.aggregate_type,
            from_sequence: proto.from_sequence,
            to_sequence: proto.to_sequence,
            max_count: proto.max_count,
        }
    }
}

impl From<proto::GetEventsByTypeRequest> for GetEventsByTypeRequest {
    fn from(proto: proto::GetEventsByTypeRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            event_type: proto.event_type,
            from_timestamp: proto.from_timestamp,
            to_timestamp: proto.to_timestamp,
            page_size: proto.page_size,
            page_token: proto.page_token,
        }
    }
}

impl From<proto::ReconstructStateRequest> for ReconstructStateRequest {
    fn from(proto: proto::ReconstructStateRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            aggregate_id: proto.aggregate_id,
            aggregate_type: proto.aggregate_type,
            up_to_sequence: proto.up_to_sequence,
            use_snapshot: proto.use_snapshot,
        }
    }
}

impl From<proto::GetSnapshotRequest> for GetSnapshotRequest {
    fn from(proto: proto::GetSnapshotRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            aggregate_id: proto.aggregate_id,
            aggregate_type: proto.aggregate_type,
        }
    }
}

impl From<proto::CreateSnapshotRequest> for CreateSnapshotRequest {
    fn from(proto: proto::CreateSnapshotRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            aggregate_id: proto.aggregate_id,
            aggregate_type: proto.aggregate_type,
            state_data: proto.state_data,
            version: proto.version,
            source_service: proto.source_service,
        }
    }
}

impl From<proto::SubscribeToEventsRequest> for SubscribeToEventsRequest {
    fn from(proto: proto::SubscribeToEventsRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            aggregate_types: proto.aggregate_types,
            event_types: proto.event_types,
            from_global_position: proto.from_global_position,
            consumer_group: proto.consumer_group,
            consumer_id: proto.consumer_id,
        }
    }
}

// ============================================================================
// Request Types - Domain → Proto
// ============================================================================

impl From<StoreEventRequest> for proto::StoreEventRequest {
    fn from(domain: StoreEventRequest) -> Self {
        Self {
            correlation_id: domain.correlation_id,
            aggregate_id: domain.aggregate_id,
            aggregate_type: domain.aggregate_type,
            event_type: domain.event_type,
            event_data: domain.event_data,
            metadata: domain.metadata,
            expected_version: domain.expected_version,
            causation_id: domain.causation_id,
            source_service: domain.source_service,
        }
    }
}

impl From<StoreBatchEventsRequest> for proto::StoreBatchEventsRequest {
    fn from(domain: StoreBatchEventsRequest) -> Self {
        Self {
            correlation_id: domain.correlation_id,
            aggregate_id: domain.aggregate_id,
            aggregate_type: domain.aggregate_type,
            events: domain.events.into_iter().map(|e| e.into()).collect(),
            expected_version: domain.expected_version,
            source_service: domain.source_service,
        }
    }
}

impl From<GetEventsRequest> for proto::GetEventsRequest {
    fn from(domain: GetEventsRequest) -> Self {
        Self {
            correlation_id: domain.correlation_id,
            aggregate_id: domain.aggregate_id,
            aggregate_type: domain.aggregate_type,
            from_sequence: domain.from_sequence,
            to_sequence: domain.to_sequence,
            max_count: domain.max_count,
        }
    }
}

impl From<GetEventsByTypeRequest> for proto::GetEventsByTypeRequest {
    fn from(domain: GetEventsByTypeRequest) -> Self {
        Self {
            correlation_id: domain.correlation_id,
            event_type: domain.event_type,
            from_timestamp: domain.from_timestamp,
            to_timestamp: domain.to_timestamp,
            page_size: domain.page_size,
            page_token: domain.page_token,
        }
    }
}

impl From<ReconstructStateRequest> for proto::ReconstructStateRequest {
    fn from(domain: ReconstructStateRequest) -> Self {
        Self {
            correlation_id: domain.correlation_id,
            aggregate_id: domain.aggregate_id,
            aggregate_type: domain.aggregate_type,
            up_to_sequence: domain.up_to_sequence,
            use_snapshot: domain.use_snapshot,
        }
    }
}

impl From<GetSnapshotRequest> for proto::GetSnapshotRequest {
    fn from(domain: GetSnapshotRequest) -> Self {
        Self {
            correlation_id: domain.correlation_id,
            aggregate_id: domain.aggregate_id,
            aggregate_type: domain.aggregate_type,
        }
    }
}

impl From<CreateSnapshotRequest> for proto::CreateSnapshotRequest {
    fn from(domain: CreateSnapshotRequest) -> Self {
        Self {
            correlation_id: domain.correlation_id,
            aggregate_id: domain.aggregate_id,
            aggregate_type: domain.aggregate_type,
            state_data: domain.state_data,
            version: domain.version,
            source_service: domain.source_service,
        }
    }
}

impl From<SubscribeToEventsRequest> for proto::SubscribeToEventsRequest {
    fn from(domain: SubscribeToEventsRequest) -> Self {
        Self {
            correlation_id: domain.correlation_id,
            aggregate_types: domain.aggregate_types,
            event_types: domain.event_types,
            from_global_position: domain.from_global_position,
            consumer_group: domain.consumer_group,
            consumer_id: domain.consumer_id,
        }
    }
}

// ============================================================================
// Data Types (Response Data) - Proto → Domain
// ============================================================================

impl From<proto::StoreEventData> for StoreEventData {
    fn from(proto: proto::StoreEventData) -> Self {
        Self {
            event_id: proto.event_id,
            sequence_number: proto.sequence_number,
            global_position: proto.global_position,
            stored_at: proto.stored_at,
        }
    }
}

impl From<proto::StoreBatchEventsData> for StoreBatchEventsData {
    fn from(proto: proto::StoreBatchEventsData) -> Self {
        Self {
            event_ids: proto.event_ids,
            first_sequence_number: proto.first_sequence_number,
            last_sequence_number: proto.last_sequence_number,
            stored_at: proto.stored_at,
        }
    }
}

impl From<proto::GetEventsData> for GetEventsData {
    fn from(proto: proto::GetEventsData) -> Self {
        Self {
            events: proto.events.into_iter().map(|e| e.into()).collect(),
            total_count: proto.total_count,
            next_page_token: proto.next_page_token,
        }
    }
}

impl From<proto::ReconstructStateData> for ReconstructStateData {
    fn from(proto: proto::ReconstructStateData) -> Self {
        Self {
            aggregate_id: proto.aggregate_id,
            aggregate_type: proto.aggregate_type,
            state_data: proto.state_data,
            current_version: proto.current_version,
            events_applied: proto.events_applied,
            last_event_at: proto.last_event_at,
            from_snapshot: proto.from_snapshot,
        }
    }
}

impl From<proto::GetSnapshotData> for GetSnapshotData {
    fn from(proto: proto::GetSnapshotData) -> Self {
        Self {
            found: proto.found,
            snapshot: proto.snapshot.map(|s| s.into()),
        }
    }
}

impl From<proto::CreateSnapshotData> for CreateSnapshotData {
    fn from(proto: proto::CreateSnapshotData) -> Self {
        Self {
            snapshot_id: proto.snapshot_id,
            created_at: proto.created_at,
        }
    }
}

// ============================================================================
// Data Types (Response Data) - Domain → Proto
// ============================================================================

impl From<StoreEventData> for proto::StoreEventData {
    fn from(domain: StoreEventData) -> Self {
        Self {
            event_id: domain.event_id,
            sequence_number: domain.sequence_number,
            global_position: domain.global_position,
            stored_at: domain.stored_at,
        }
    }
}

impl From<StoreBatchEventsData> for proto::StoreBatchEventsData {
    fn from(domain: StoreBatchEventsData) -> Self {
        Self {
            event_ids: domain.event_ids,
            first_sequence_number: domain.first_sequence_number,
            last_sequence_number: domain.last_sequence_number,
            stored_at: domain.stored_at,
        }
    }
}

impl From<GetEventsData> for proto::GetEventsData {
    fn from(domain: GetEventsData) -> Self {
        Self {
            events: domain.events.into_iter().map(|e| e.into()).collect(),
            total_count: domain.total_count,
            next_page_token: domain.next_page_token,
        }
    }
}

impl From<ReconstructStateData> for proto::ReconstructStateData {
    fn from(domain: ReconstructStateData) -> Self {
        Self {
            aggregate_id: domain.aggregate_id,
            aggregate_type: domain.aggregate_type,
            state_data: domain.state_data,
            current_version: domain.current_version,
            events_applied: domain.events_applied,
            last_event_at: domain.last_event_at,
            from_snapshot: domain.from_snapshot,
        }
    }
}

impl From<GetSnapshotData> for proto::GetSnapshotData {
    fn from(domain: GetSnapshotData) -> Self {
        Self {
            found: domain.found,
            snapshot: domain.snapshot.map(|s| s.into()),
        }
    }
}

impl From<CreateSnapshotData> for proto::CreateSnapshotData {
    fn from(domain: CreateSnapshotData) -> Self {
        Self {
            snapshot_id: domain.snapshot_id,
            created_at: domain.created_at,
        }
    }
}

// ============================================================================
// Core Domain Types - Proto → Domain
// ============================================================================

impl From<proto::StoredEvent> for StoredEvent {
    fn from(proto: proto::StoredEvent) -> Self {
        Self {
            event_id: proto.event_id,
            aggregate_id: proto.aggregate_id,
            aggregate_type: proto.aggregate_type,
            event_type: proto.event_type,
            event_data: proto.event_data,
            metadata: proto.metadata,
            sequence_number: proto.sequence_number,
            global_position: proto.global_position,
            correlation_id: proto.correlation_id,
            causation_id: proto.causation_id,
            source_service: proto.source_service,
            created_at: proto.created_at,
        }
    }
}

impl From<proto::AggregateSnapshot> for AggregateSnapshot {
    fn from(proto: proto::AggregateSnapshot) -> Self {
        Self {
            snapshot_id: proto.snapshot_id,
            aggregate_id: proto.aggregate_id,
            aggregate_type: proto.aggregate_type,
            state_data: proto.state_data,
            version: proto.version,
            created_at: proto.created_at,
            source_service: proto.source_service,
        }
    }
}

impl From<proto::BatchEventData> for BatchEventData {
    fn from(proto: proto::BatchEventData) -> Self {
        Self {
            event_type: proto.event_type,
            event_data: proto.event_data,
            metadata: proto.metadata,
            causation_id: proto.causation_id,
        }
    }
}

impl From<proto::EventNotification> for EventNotification {
    fn from(proto: proto::EventNotification) -> Self {
        Self {
            event: proto.event.map(|e| e.into()),
            global_position: proto.global_position,
            received_at: proto.received_at,
        }
    }
}

// ============================================================================
// Core Domain Types - Domain → Proto
// ============================================================================

impl From<StoredEvent> for proto::StoredEvent {
    fn from(domain: StoredEvent) -> Self {
        Self {
            event_id: domain.event_id,
            aggregate_id: domain.aggregate_id,
            aggregate_type: domain.aggregate_type,
            event_type: domain.event_type,
            event_data: domain.event_data,
            metadata: domain.metadata,
            sequence_number: domain.sequence_number,
            global_position: domain.global_position,
            correlation_id: domain.correlation_id,
            causation_id: domain.causation_id,
            source_service: domain.source_service,
            created_at: domain.created_at,
        }
    }
}

impl From<AggregateSnapshot> for proto::AggregateSnapshot {
    fn from(domain: AggregateSnapshot) -> Self {
        Self {
            snapshot_id: domain.snapshot_id,
            aggregate_id: domain.aggregate_id,
            aggregate_type: domain.aggregate_type,
            state_data: domain.state_data,
            version: domain.version,
            created_at: domain.created_at,
            source_service: domain.source_service,
        }
    }
}

impl From<BatchEventData> for proto::BatchEventData {
    fn from(domain: BatchEventData) -> Self {
        Self {
            event_type: domain.event_type,
            event_data: domain.event_data,
            metadata: domain.metadata,
            causation_id: domain.causation_id,
        }
    }
}

impl From<EventNotification> for proto::EventNotification {
    fn from(domain: EventNotification) -> Self {
        Self {
            event: domain.event.map(|e| e.into()),
            global_position: domain.global_position,
            received_at: domain.received_at,
        }
    }
}

// ============================================================================
// Storage Types - Proto → Domain
// ============================================================================

impl From<proto::StoredEventStorage> for StoredEventStorage {
    fn from(proto: proto::StoredEventStorage) -> Self {
        Self {
            event_id: proto.event_id,
            aggregate_id: proto.aggregate_id,
            aggregate_type: proto.aggregate_type,
            event_type: proto.event_type,
            event_data: proto.event_data,
            metadata_blob: proto.metadata_blob,
            sequence_number: proto.sequence_number,
            global_position: proto.global_position,
            correlation_id: proto.correlation_id,
            causation_id: proto.causation_id,
            source_service: proto.source_service,
            created_at: proto.created_at,
        }
    }
}

impl From<proto::AggregateSnapshotStorage> for AggregateSnapshotStorage {
    fn from(proto: proto::AggregateSnapshotStorage) -> Self {
        Self {
            snapshot_id: proto.snapshot_id,
            aggregate_id: proto.aggregate_id,
            aggregate_type: proto.aggregate_type,
            state_data: proto.state_data,
            version: proto.version,
            created_at: proto.created_at,
            source_service: proto.source_service,
        }
    }
}

// ============================================================================
// Storage Types - Domain → Proto
// ============================================================================

impl From<StoredEventStorage> for proto::StoredEventStorage {
    fn from(domain: StoredEventStorage) -> Self {
        Self {
            event_id: domain.event_id,
            aggregate_id: domain.aggregate_id,
            aggregate_type: domain.aggregate_type,
            event_type: domain.event_type,
            event_data: domain.event_data,
            metadata_blob: domain.metadata_blob,
            sequence_number: domain.sequence_number,
            global_position: domain.global_position,
            correlation_id: domain.correlation_id,
            causation_id: domain.causation_id,
            source_service: domain.source_service,
            created_at: domain.created_at,
        }
    }
}

impl From<AggregateSnapshotStorage> for proto::AggregateSnapshotStorage {
    fn from(domain: AggregateSnapshotStorage) -> Self {
        Self {
            snapshot_id: domain.snapshot_id,
            aggregate_id: domain.aggregate_id,
            aggregate_type: domain.aggregate_type,
            state_data: domain.state_data,
            version: domain.version,
            created_at: domain.created_at,
            source_service: domain.source_service,
        }
    }
}
