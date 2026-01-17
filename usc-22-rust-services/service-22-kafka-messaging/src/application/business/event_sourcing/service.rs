//! Event Sourcing Service
//!
//! Business logic for event store, state reconstruction, and snapshots.

// External crates
use std::sync::Arc;
use std::time::Instant;
use tracing::{debug, info};

// Crate modules
use crate::application::{
    models::event_sourcing::*,
    repository::{EventSourcingRepository, StoreEventParams},
};
use crate::infrastructure::{ensure_correlation_id, MetricsRegistry, Result};

/// Snapshot threshold - create snapshot after this many events
const SNAPSHOT_THRESHOLD: i64 = 100;

/// Event Sourcing Service
pub struct EventSourcingService {
    repository: Arc<EventSourcingRepository>,
    metrics: Arc<MetricsRegistry>,
}

impl EventSourcingService {
    /// Create new event sourcing service
    pub fn new(repository: Arc<EventSourcingRepository>, metrics: Arc<MetricsRegistry>) -> Self {
        Self {
            repository,
            metrics,
        }
    }

    /// Store a single event
    pub async fn store_event(&self, request: StoreEventRequest) -> Result<StoreEventData> {
        let start = Instant::now();
        let correlation_id = ensure_correlation_id(&request.correlation_id);

        info!(
            correlation_id = ?correlation_id,
            aggregate_id = ?request.aggregate_id,
            event_type = %request.event_type,
            "Storing event"
        );

        // Validate request
        if request.aggregate_id.is_empty() {
            return Err(crate::infrastructure::Error::new(
                crate::infrastructure::ErrorCode::InvalidInput,
                "aggregate_id is required",
            ));
        }
        if request.aggregate_type.is_empty() {
            return Err(crate::infrastructure::Error::new(
                crate::infrastructure::ErrorCode::InvalidInput,
                "aggregate_type is required",
            ));
        }
        if request.event_type.is_empty() {
            return Err(crate::infrastructure::Error::new(
                crate::infrastructure::ErrorCode::InvalidInput,
                "event_type is required",
            ));
        }

        // Store event
        let stored_event = self
            .repository
            .store_event(StoreEventParams {
                aggregate_id: &request.aggregate_id,
                aggregate_type: &request.aggregate_type,
                event_type: &request.event_type,
                event_data: &request.event_data,
                metadata: &request.metadata,
                expected_version: request.expected_version,
                correlation_id: &correlation_id,
                causation_id: request.causation_id.as_deref(),
                source_service: request.source_service.as_deref(),
            })
            .await?;

        // Record metrics
        self.metrics
            .record_duration("event_sourcing.store_event", start.elapsed());
        self.metrics.increment_counter(
            "events_stored_total",
            &[
                ("aggregate_type", &request.aggregate_type),
                ("event_type", &request.event_type),
                ("status", "success"),
            ],
        );

        info!(
            correlation_id = ?correlation_id,
            event_id = ?stored_event.event_id,
            sequence_number = %stored_event.sequence_number,
            "✓ Event stored"
        );

        Ok(StoreEventData {
            event_id: stored_event.event_id,
            sequence_number: stored_event.sequence_number,
            global_position: stored_event.global_position,
            stored_at: stored_event.created_at,
        })
    }

    /// Store multiple events atomically
    pub async fn store_batch_events(
        &self,
        request: StoreBatchEventsRequest,
    ) -> Result<StoreBatchEventsData> {
        let start = Instant::now();
        let correlation_id = ensure_correlation_id(&request.correlation_id);

        info!(
            correlation_id = ?correlation_id,
            aggregate_id = ?request.aggregate_id,
            event_count = %request.events.len(),
            "Storing batch events"
        );

        // Validate request
        if request.aggregate_id.is_empty() {
            return Err(crate::infrastructure::Error::new(
                crate::infrastructure::ErrorCode::InvalidInput,
                "aggregate_id is required",
            ));
        }
        if request.aggregate_type.is_empty() {
            return Err(crate::infrastructure::Error::new(
                crate::infrastructure::ErrorCode::InvalidInput,
                "aggregate_type is required",
            ));
        }
        if request.events.is_empty() {
            return Err(crate::infrastructure::Error::new(
                crate::infrastructure::ErrorCode::InvalidInput,
                "events cannot be empty",
            ));
        }

        // Store events
        let domain_events: Vec<crate::application::models::event_sourcing::BatchEventData> =
            request.events.into_iter().collect();

        let stored_events = self
            .repository
            .store_batch_events(
                &request.aggregate_id,
                &request.aggregate_type,
                &domain_events,
                request.expected_version,
                &correlation_id,
                request.source_service.as_deref(),
            )
            .await?;

        let event_ids: Vec<Vec<u8>> = stored_events.iter().map(|e| e.event_id.clone()).collect();
        let first_seq = stored_events
            .first()
            .map(|e| e.sequence_number)
            .unwrap_or(0);
        let last_seq = stored_events.last().map(|e| e.sequence_number).unwrap_or(0);
        let stored_at = stored_events.first().and_then(|e| e.created_at);

        // Record metrics
        self.metrics
            .record_duration("event_sourcing.store_batch_events", start.elapsed());
        self.metrics.increment_counter(
            "events_stored_total",
            &[
                ("aggregate_type", &request.aggregate_type),
                ("batch_size", &stored_events.len().to_string()),
                ("status", "success"),
            ],
        );

        info!(
            correlation_id = ?correlation_id,
            event_count = %stored_events.len(),
            first_sequence = %first_seq,
            last_sequence = %last_seq,
            "✓ Batch events stored"
        );

        Ok(StoreBatchEventsData {
            event_ids,
            first_sequence_number: first_seq,
            last_sequence_number: last_seq,
            stored_at,
        })
    }

    /// Get events for an aggregate
    pub async fn get_events(&self, request: GetEventsRequest) -> Result<GetEventsData> {
        let start = Instant::now();
        let correlation_id = ensure_correlation_id(&request.correlation_id);

        debug!(
            correlation_id = ?correlation_id,
            aggregate_id = ?request.aggregate_id,
            "Getting events"
        );

        // Validate request
        if request.aggregate_id.is_empty() {
            return Err(crate::infrastructure::Error::new(
                crate::infrastructure::ErrorCode::InvalidInput,
                "aggregate_id is required",
            ));
        }
        if request.aggregate_type.is_empty() {
            return Err(crate::infrastructure::Error::new(
                crate::infrastructure::ErrorCode::InvalidInput,
                "aggregate_type is required",
            ));
        }

        // Get events
        let events = self
            .repository
            .get_events(
                &request.aggregate_id,
                &request.aggregate_type,
                request.from_sequence,
                request.to_sequence,
                request.max_count,
            )
            .await?;

        let total_count = events.len() as i32;

        // Record metrics
        self.metrics
            .record_duration("event_sourcing.get_events", start.elapsed());
        self.metrics.increment_counter(
            "events_retrieved_total",
            &[
                ("aggregate_type", &request.aggregate_type),
                ("count", &total_count.to_string()),
                ("status", "success"),
            ],
        );

        debug!(
            correlation_id = ?correlation_id,
            count = %total_count,
            "Events retrieved"
        );

        Ok(GetEventsData {
            events,
            total_count,
            next_page_token: String::new(),
        })
    }

    /// Get events by type
    pub async fn get_events_by_type(
        &self,
        request: GetEventsByTypeRequest,
    ) -> Result<GetEventsData> {
        let start = Instant::now();
        let correlation_id = ensure_correlation_id(&request.correlation_id);

        debug!(
            correlation_id = ?correlation_id,
            event_type = %request.event_type,
            "Getting events by type"
        );

        // Validate request
        if request.event_type.is_empty() {
            return Err(crate::infrastructure::Error::new(
                crate::infrastructure::ErrorCode::InvalidInput,
                "event_type is required",
            ));
        }

        // Convert proto Timestamp to DateTime<Utc>
        let from_timestamp = request
            .from_timestamp
            .and_then(|ts| chrono::DateTime::from_timestamp(ts.seconds, ts.nanos as u32));
        let to_timestamp = request
            .to_timestamp
            .and_then(|ts| chrono::DateTime::from_timestamp(ts.seconds, ts.nanos as u32));

        // Get events
        let events = self
            .repository
            .get_events_by_type(
                &request.event_type,
                from_timestamp,
                to_timestamp,
                request.page_size,
            )
            .await?;

        let total_count = events.len() as i32;

        // Record metrics
        self.metrics
            .record_duration("event_sourcing.get_events_by_type", start.elapsed());

        debug!(
            correlation_id = ?correlation_id,
            count = %total_count,
            "Events by type retrieved"
        );

        Ok(GetEventsData {
            events,
            total_count,
            next_page_token: String::new(),
        })
    }

    /// Reconstruct aggregate state from events
    pub async fn reconstruct_state(
        &self,
        request: ReconstructStateRequest,
    ) -> Result<ReconstructStateData> {
        let start = Instant::now();
        let correlation_id = ensure_correlation_id(&request.correlation_id);

        info!(
            correlation_id = ?correlation_id,
            aggregate_id = ?request.aggregate_id,
            use_snapshot = %request.use_snapshot,
            "Reconstructing state"
        );

        // Validate request
        if request.aggregate_id.is_empty() {
            return Err(crate::infrastructure::Error::new(
                crate::infrastructure::ErrorCode::InvalidInput,
                "aggregate_id is required",
            ));
        }
        if request.aggregate_type.is_empty() {
            return Err(crate::infrastructure::Error::new(
                crate::infrastructure::ErrorCode::InvalidInput,
                "aggregate_type is required",
            ));
        }

        let mut state_data = Vec::new();
        let mut events_applied = 0;
        let mut from_snapshot = false;
        let mut current_version = 0i64;
        let mut last_event_at = None;

        // Try to use snapshot if enabled
        if request.use_snapshot {
            if let Some(snapshot) = self
                .repository
                .get_snapshot(&request.aggregate_id, &request.aggregate_type)
                .await?
            {
                state_data = snapshot.state_data;
                current_version = snapshot.version;
                from_snapshot = true;

                debug!(
                    correlation_id = ?correlation_id,
                    snapshot_version = %snapshot.version,
                    "Using snapshot as base state"
                );
            }
        }

        // Get events after snapshot (or all events if no snapshot)
        let from_sequence = if from_snapshot {
            current_version + 1
        } else {
            0
        };

        let to_sequence = if request.up_to_sequence > 0 {
            request.up_to_sequence
        } else {
            i64::MAX
        };

        let events = self
            .repository
            .get_events(
                &request.aggregate_id,
                &request.aggregate_type,
                from_sequence,
                to_sequence,
                0, // No limit
            )
            .await?;

        // Apply events to reconstruct state
        // Note: In a real implementation, you would have domain-specific logic
        // to apply each event to the state. Here we just concatenate event data
        // as a simple example.
        for event in &events {
            // In practice, you would deserialize state_data and event_data,
            // apply the event to the state, and serialize back
            state_data.extend_from_slice(&event.event_data);
            events_applied += 1;
            current_version = event.sequence_number;
            last_event_at = event.created_at;
        }

        // Record metrics
        self.metrics
            .record_duration("event_sourcing.reconstruct_state", start.elapsed());
        self.metrics.increment_counter(
            "state_reconstructions_total",
            &[("aggregate_type", &request.aggregate_type)],
        );

        info!(
            correlation_id = ?correlation_id,
            events_applied = %events_applied,
            current_version = %current_version,
            from_snapshot = %from_snapshot,
            "✓ State reconstructed"
        );

        Ok(ReconstructStateData {
            aggregate_id: request.aggregate_id,
            aggregate_type: request.aggregate_type,
            state_data,
            current_version,
            events_applied,
            last_event_at,
            from_snapshot,
        })
    }

    /// Get snapshot for an aggregate
    pub async fn get_snapshot(&self, request: GetSnapshotRequest) -> Result<GetSnapshotData> {
        let start = Instant::now();
        let correlation_id = ensure_correlation_id(&request.correlation_id);

        debug!(
            correlation_id = ?correlation_id,
            aggregate_id = ?request.aggregate_id,
            "Getting snapshot"
        );

        // Validate request
        if request.aggregate_id.is_empty() {
            return Err(crate::infrastructure::Error::new(
                crate::infrastructure::ErrorCode::InvalidInput,
                "aggregate_id is required",
            ));
        }
        if request.aggregate_type.is_empty() {
            return Err(crate::infrastructure::Error::new(
                crate::infrastructure::ErrorCode::InvalidInput,
                "aggregate_type is required",
            ));
        }

        // Get snapshot
        let snapshot = self
            .repository
            .get_snapshot(&request.aggregate_id, &request.aggregate_type)
            .await?;

        // Record metrics
        self.metrics
            .record_duration("event_sourcing.get_snapshot", start.elapsed());

        let found = snapshot.is_some();

        debug!(
            correlation_id = ?correlation_id,
            found = %found,
            "Snapshot query completed"
        );

        Ok(GetSnapshotData { found, snapshot })
    }

    /// Create snapshot for an aggregate
    pub async fn create_snapshot(
        &self,
        request: CreateSnapshotRequest,
    ) -> Result<CreateSnapshotData> {
        let start = Instant::now();
        let correlation_id = ensure_correlation_id(&request.correlation_id);

        info!(
            correlation_id = ?correlation_id,
            aggregate_id = ?request.aggregate_id,
            version = %request.version,
            "Creating snapshot"
        );

        // Validate request
        if request.aggregate_id.is_empty() {
            return Err(crate::infrastructure::Error::new(
                crate::infrastructure::ErrorCode::InvalidInput,
                "aggregate_id is required",
            ));
        }
        if request.aggregate_type.is_empty() {
            return Err(crate::infrastructure::Error::new(
                crate::infrastructure::ErrorCode::InvalidInput,
                "aggregate_type is required",
            ));
        }

        // Create snapshot
        let snapshot = self
            .repository
            .create_snapshot(
                &request.aggregate_id,
                &request.aggregate_type,
                &request.state_data,
                request.version,
                request.source_service.as_deref(),
            )
            .await?;

        // Record metrics
        self.metrics
            .record_duration("event_sourcing.create_snapshot", start.elapsed());
        self.metrics.increment_counter(
            "snapshots_created_total",
            &[("aggregate_type", &request.aggregate_type)],
        );

        info!(
            correlation_id = ?correlation_id,
            snapshot_id = ?snapshot.snapshot_id,
            "✓ Snapshot created"
        );

        Ok(CreateSnapshotData {
            snapshot_id: snapshot.snapshot_id,
            created_at: snapshot.created_at,
        })
    }

    /// Automatically create snapshot if threshold is reached
    pub async fn maybe_create_snapshot(
        &self,
        aggregate_id: &[u8],
        aggregate_type: &str,
        current_version: i64,
        state_data: &[u8],
        source_service: Option<&str>,
    ) -> Result<Option<AggregateSnapshot>> {
        // Check if we should create a snapshot
        if current_version % SNAPSHOT_THRESHOLD != 0 {
            return Ok(None);
        }

        info!(
            aggregate_id = ?aggregate_id,
            version = %current_version,
            "Auto-creating snapshot at threshold"
        );

        let snapshot = self
            .repository
            .create_snapshot(
                aggregate_id,
                aggregate_type,
                state_data,
                current_version,
                source_service,
            )
            .await?;

        self.metrics.increment_counter(
            "snapshots_auto_created_total",
            &[("aggregate_type", aggregate_type)],
        );

        Ok(Some(snapshot))
    }

    /// Initialize event store tables
    pub async fn init_tables(&self) -> Result<()> {
        self.repository.init_tables().await
    }
}
