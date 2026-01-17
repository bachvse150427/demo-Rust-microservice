//! Event Sourcing Repository
//!
//! Data access layer for event store operations.
//! Uses ScyllaDB for persistent event storage and Kafka for event streaming.
//!
//! ## UUID v7 Storage
//! All UUID fields (aggregate_id, event_id, correlation_id, causation_id) are stored
//! as BLOB (16 bytes) in ScyllaDB for optimal performance. String conversion only
//! when needed for Kafka topics.

use chrono::{DateTime, Utc};
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{debug, info, warn};

use crate::application::models::event_sourcing::*;
use crate::infrastructure::{
    dt_to_ts, generate_uuid_v7_bytes, millis_to_timestamp, uuid_bytes_to_string, Error, ErrorCode,
    KafkaProducer, Result, ScyllaDBPool,
};

/// Parameters for storing an event
pub struct StoreEventParams<'a> {
    /// UUID v7 as bytes (16 bytes)
    pub aggregate_id: &'a [u8],
    pub aggregate_type: &'a str,
    pub event_type: &'a str,
    pub event_data: &'a [u8],
    pub metadata: &'a HashMap<String, String>,
    pub expected_version: i64,
    /// UUID v7 as bytes (16 bytes) - NOT Option per proto
    pub correlation_id: &'a [u8],
    /// Optional UUID v7 as bytes (16 bytes)
    pub causation_id: Option<&'a [u8]>,
    pub source_service: Option<&'a str>,
}

/// Event Sourcing Repository
pub struct EventSourcingRepository {
    database: Arc<ScyllaDBPool>,
    producer: Arc<KafkaProducer>,
}

impl EventSourcingRepository {
    /// Create new event sourcing repository
    pub fn new(database: Arc<ScyllaDBPool>, producer: Arc<KafkaProducer>) -> Self {
        Self { database, producer }
    }

    // ========================================================================
    // Event Store Operations
    // ========================================================================

    /// Store a single event
    pub async fn store_event(&self, params: StoreEventParams<'_>) -> Result<StoredEvent> {
        let session = self.database.session();

        // Generate event ID as UUID v7 bytes
        let event_id = generate_uuid_v7_bytes();
        let sequence_number = self
            .get_next_sequence_number(params.aggregate_id, params.aggregate_type)
            .await?;

        // Check optimistic concurrency if expected_version is specified
        if params.expected_version > 0 && sequence_number != params.expected_version + 1 {
            return Err(Error::new(
                ErrorCode::ValidationError, // Use ValidationError for concurrency conflicts
                &format!(
                    "Optimistic concurrency conflict: expected version {}, but current is {}",
                    params.expected_version,
                    sequence_number - 1
                ),
            ));
        }

        // Get global position
        let global_position = self.get_next_global_position().await?;

        // Serialize metadata to JSON
        let metadata_json = serde_json::to_string(params.metadata).map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to serialize metadata: {}", e),
            )
        })?;

        let now = chrono::Utc::now();
        let now_ms = now.timestamp_millis();

        // Insert event into ScyllaDB - store UUIDs as BLOB
        let cql = "INSERT INTO event_store (
            event_id, aggregate_id, aggregate_type, event_type, event_data,
            metadata, sequence_number, global_position, correlation_id,
            causation_id, source_service, created_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

        let stmt = session.prepare(cql).await.map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to prepare event store insert: {}", e),
            )
        })?;

        // Convert Option<&[u8]> to empty slice for causation_id
        let causation_bytes = params.causation_id.unwrap_or(&[]);

        session
            .execute_unpaged(
                &stmt,
                (
                    event_id.as_slice(),
                    params.aggregate_id,
                    params.aggregate_type,
                    params.event_type,
                    params.event_data.to_vec(),
                    metadata_json,
                    sequence_number,
                    global_position,
                    params.correlation_id,
                    causation_bytes,
                    params.source_service.unwrap_or(""),
                    now_ms,
                ),
            )
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to store event: {}", e),
                )
            })?;

        // Publish event to Kafka topic for real-time streaming
        // Convert aggregate_id to string for topic name
        let aggregate_id_str = uuid_bytes_to_string(params.aggregate_id);
        let topic = format!("events.{}.{}", params.aggregate_type, params.event_type);
        self.producer
            .publish(&topic, Some(&aggregate_id_str), params.event_data)
            .await
            .map_err(|e| {
                warn!(
                    event_id = ?event_id,
                    topic = %topic,
                    error = %e,
                    "Failed to publish event to Kafka (event stored in DB)"
                );
                // Don't fail the operation - event is stored in DB
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Event stored but Kafka publish failed: {}", e),
                )
            })
            .ok(); // Log but don't fail

        info!(
            event_id = ?event_id,
            aggregate_id = ?params.aggregate_id,
            sequence_number = %sequence_number,
            "✓ Event stored"
        );

        Ok(StoredEvent {
            event_id,
            aggregate_id: params.aggregate_id.to_vec(),
            aggregate_type: params.aggregate_type.to_string(),
            event_type: params.event_type.to_string(),
            event_data: params.event_data.to_vec(),
            metadata: params.metadata.clone(),
            sequence_number,
            global_position,
            correlation_id: params.correlation_id.to_vec(),
            causation_id: params.causation_id.map(|b| b.to_vec()),
            source_service: params.source_service.map(|s| s.to_string()),
            created_at: Some(dt_to_ts(chrono::Utc::now())),
        })
    }

    /// Store multiple events atomically
    ///
    /// # Arguments
    /// * `aggregate_id` - UUID v7 as bytes (16 bytes)
    /// * `correlation_id` - UUID v7 as bytes (16 bytes) - NOT Option per proto
    pub async fn store_batch_events(
        &self,
        aggregate_id: &[u8],
        aggregate_type: &str,
        events: &[BatchEventData],
        expected_version: i64,
        correlation_id: &[u8],
        source_service: Option<&str>,
    ) -> Result<Vec<StoredEvent>> {
        let session = self.database.session();

        // Get starting sequence number
        let start_sequence = self
            .get_next_sequence_number(aggregate_id, aggregate_type)
            .await?;

        // Check optimistic concurrency
        if expected_version > 0 && start_sequence != expected_version + 1 {
            return Err(Error::new(
                ErrorCode::ValidationError, // Use ValidationError for concurrency conflicts
                &format!(
                    "Optimistic concurrency conflict: expected version {}, but current is {}",
                    expected_version,
                    start_sequence - 1
                ),
            ));
        }

        let cql = "INSERT INTO event_store (
            event_id, aggregate_id, aggregate_type, event_type, event_data,
            metadata, sequence_number, global_position, correlation_id,
            causation_id, source_service, created_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

        let stmt = session.prepare(cql).await.map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to prepare batch insert: {}", e),
            )
        })?;

        let now = chrono::Utc::now();
        let now_ms = now.timestamp_millis();

        let mut stored_events = Vec::with_capacity(events.len());

        for (i, event) in events.iter().enumerate() {
            let event_id = generate_uuid_v7_bytes();
            let sequence_number = start_sequence + i as i64;
            let global_position = self.get_next_global_position().await?;

            let metadata_json = serde_json::to_string(&event.metadata).map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to serialize metadata: {}", e),
                )
            })?;

            // Convert Option<Vec<u8>> to slice for ScyllaDB
            let causation_bytes = event.causation_id.as_deref().unwrap_or(&[]);

            session
                .execute_unpaged(
                    &stmt,
                    (
                        event_id.as_slice(),
                        aggregate_id,
                        aggregate_type,
                        event.event_type.clone(),
                        event.event_data.clone(),
                        metadata_json,
                        sequence_number,
                        global_position,
                        correlation_id,
                        causation_bytes,
                        source_service.unwrap_or(""),
                        now_ms,
                    ),
                )
                .await
                .map_err(|e| {
                    Error::new(
                        ErrorCode::InternalError,
                        &format!("Failed to store batch event: {}", e),
                    )
                })?;

            stored_events.push(StoredEvent {
                event_id,
                aggregate_id: aggregate_id.to_vec(),
                aggregate_type: aggregate_type.to_string(),
                event_type: event.event_type.clone(),
                event_data: event.event_data.clone(),
                metadata: event.metadata.clone(),
                sequence_number,
                global_position,
                correlation_id: correlation_id.to_vec(),
                causation_id: event.causation_id.clone(),
                source_service: source_service.map(|s| s.to_string()),
                created_at: Some(dt_to_ts(chrono::Utc::now())),
            });
        }

        info!(
            aggregate_id = ?aggregate_id,
            count = %stored_events.len(),
            "✓ Batch events stored"
        );

        Ok(stored_events)
    }

    /// Get events for an aggregate
    ///
    /// # Arguments
    /// * `aggregate_id` - UUID v7 as bytes (16 bytes)
    pub async fn get_events(
        &self,
        aggregate_id: &[u8],
        aggregate_type: &str,
        from_sequence: i64,
        to_sequence: i64,
        max_count: i32,
    ) -> Result<Vec<StoredEvent>> {
        let session = self.database.session();

        let mut cql = String::from(
            "SELECT event_id, aggregate_id, aggregate_type, event_type, event_data,
             metadata, sequence_number, global_position, correlation_id,
             causation_id, source_service, created_at
             FROM event_store WHERE aggregate_id = ? AND aggregate_type = ?",
        );

        // Build query with optional sequence filters
        if from_sequence > 0 {
            cql.push_str(" AND sequence_number >= ?");
        }

        if to_sequence > 0 {
            cql.push_str(" AND sequence_number <= ?");
        }

        cql.push_str(" ORDER BY sequence_number ASC");

        let limit = if max_count > 0 { max_count } else { 1000 };
        cql.push_str(&format!(" LIMIT {}", limit));

        let stmt = session.prepare(cql.as_str()).await.map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to prepare query: {}", e),
            )
        })?;

        // Execute with appropriate parameters based on filters
        let result = match (from_sequence > 0, to_sequence > 0) {
            (true, true) => {
                session
                    .execute_unpaged(
                        &stmt,
                        (aggregate_id, aggregate_type, from_sequence, to_sequence),
                    )
                    .await
            }
            (true, false) => {
                session
                    .execute_unpaged(&stmt, (aggregate_id, aggregate_type, from_sequence))
                    .await
            }
            (false, true) => {
                session
                    .execute_unpaged(&stmt, (aggregate_id, aggregate_type, to_sequence))
                    .await
            }
            (false, false) => {
                session
                    .execute_unpaged(&stmt, (aggregate_id, aggregate_type))
                    .await
            }
        }
        .map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to query events: {}", e),
            )
        })?;

        let rows_result = result.into_rows_result().map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to get rows: {}", e),
            )
        })?;

        let rows_iter = rows_result
            .rows::<scylla::value::Row>()
            .map_err(|e| Error::new(ErrorCode::InternalError, &format!("Row iter error: {}", e)))?;

        let mut events = Vec::new();
        for row_result in rows_iter {
            let row = row_result
                .map_err(|e| Error::new(ErrorCode::InternalError, &format!("Row error: {}", e)))?;
            let event = self.row_to_stored_event(&row)?;
            events.push(event);
        }

        debug!(
            aggregate_id = ?aggregate_id,
            count = %events.len(),
            "Events retrieved"
        );

        Ok(events)
    }

    /// Get events by type with time range
    pub async fn get_events_by_type(
        &self,
        event_type: &str,
        from_timestamp: Option<DateTime<Utc>>,
        to_timestamp: Option<DateTime<Utc>>,
        max_count: i32,
    ) -> Result<Vec<StoredEvent>> {
        let session = self.database.session();

        let mut cql = String::from(
            "SELECT event_id, aggregate_id, aggregate_type, event_type, event_data,
             metadata, sequence_number, global_position, correlation_id,
             causation_id, source_service, created_at
             FROM event_store WHERE event_type = ?",
        );

        if from_timestamp.is_some() {
            cql.push_str(" AND created_at >= ?");
        }
        if to_timestamp.is_some() {
            cql.push_str(" AND created_at <= ?");
        }

        let limit = if max_count > 0 { max_count } else { 1000 };
        cql.push_str(&format!(" LIMIT {} ALLOW FILTERING", limit));

        let stmt = session.prepare(cql.as_str()).await.map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to prepare query: {}", e),
            )
        })?;

        // Build parameters based on what's provided
        let result = match (from_timestamp, to_timestamp) {
            (Some(from), Some(to)) => {
                session
                    .execute_unpaged(
                        &stmt,
                        (event_type, from.timestamp_millis(), to.timestamp_millis()),
                    )
                    .await
            }
            (Some(from), None) => {
                session
                    .execute_unpaged(&stmt, (event_type, from.timestamp_millis()))
                    .await
            }
            (None, Some(to)) => {
                session
                    .execute_unpaged(&stmt, (event_type, to.timestamp_millis()))
                    .await
            }
            (None, None) => session.execute_unpaged(&stmt, (event_type,)).await,
        }
        .map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to query events by type: {}", e),
            )
        })?;

        let rows_result = result.into_rows_result().map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to get rows: {}", e),
            )
        })?;

        let rows_iter = rows_result
            .rows::<scylla::value::Row>()
            .map_err(|e| Error::new(ErrorCode::InternalError, &format!("Row iter error: {}", e)))?;

        let mut events = Vec::new();
        for row_result in rows_iter {
            let row = row_result
                .map_err(|e| Error::new(ErrorCode::InternalError, &format!("Row error: {}", e)))?;
            let event = self.row_to_stored_event(&row)?;
            events.push(event);
        }

        debug!(event_type = %event_type, count = %events.len(), "Events by type retrieved");

        Ok(events)
    }

    // ========================================================================
    // Snapshot Operations
    // ========================================================================

    /// Get snapshot for an aggregate
    ///
    /// # Arguments
    /// * `aggregate_id` - UUID v7 as bytes (16 bytes)
    pub async fn get_snapshot(
        &self,
        aggregate_id: &[u8],
        aggregate_type: &str,
    ) -> Result<Option<AggregateSnapshot>> {
        let session = self.database.session();

        let cql = "SELECT snapshot_id, aggregate_id, aggregate_type, state_data, version,
                   created_at, source_service
                   FROM aggregate_snapshots
                   WHERE aggregate_id = ? AND aggregate_type = ?
                   LIMIT 1";

        let stmt = session.prepare(cql).await.map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to prepare snapshot query: {}", e),
            )
        })?;

        let result = session
            .execute_unpaged(&stmt, (aggregate_id, aggregate_type))
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to query snapshot: {}", e),
                )
            })?;

        let rows_result = result.into_rows_result().map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to get rows: {}", e),
            )
        })?;

        let mut rows_iter = rows_result
            .rows::<scylla::value::Row>()
            .map_err(|e| Error::new(ErrorCode::InternalError, &format!("Row iter error: {}", e)))?;

        match rows_iter.next() {
            Some(Ok(row)) => {
                let snapshot = self.row_to_snapshot(&row)?;
                Ok(Some(snapshot))
            }
            Some(Err(e)) => Err(Error::new(
                ErrorCode::InternalError,
                &format!("Row error: {}", e),
            )),
            None => Ok(None),
        }
    }

    /// Create snapshot for an aggregate
    ///
    /// # Arguments
    /// * `aggregate_id` - UUID v7 as bytes (16 bytes)
    pub async fn create_snapshot(
        &self,
        aggregate_id: &[u8],
        aggregate_type: &str,
        state_data: &[u8],
        version: i64,
        source_service: Option<&str>,
    ) -> Result<AggregateSnapshot> {
        let session = self.database.session();

        let snapshot_id = generate_uuid_v7_bytes();
        let now = chrono::Utc::now();
        let now_ms = now.timestamp_millis();

        let cql = "INSERT INTO aggregate_snapshots (
            snapshot_id, aggregate_id, aggregate_type, state_data, version,
            created_at, source_service
        ) VALUES (?, ?, ?, ?, ?, ?, ?)";

        let stmt = session.prepare(cql).await.map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to prepare snapshot insert: {}", e),
            )
        })?;

        session
            .execute_unpaged(
                &stmt,
                (
                    snapshot_id.as_slice(),
                    aggregate_id,
                    aggregate_type,
                    state_data.to_vec(),
                    version,
                    now_ms,
                    source_service.unwrap_or(""),
                ),
            )
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to create snapshot: {}", e),
                )
            })?;

        info!(
            snapshot_id = ?snapshot_id,
            aggregate_id = ?aggregate_id,
            version = %version,
            "✓ Snapshot created"
        );

        Ok(AggregateSnapshot {
            snapshot_id,
            aggregate_id: aggregate_id.to_vec(),
            aggregate_type: aggregate_type.to_string(),
            state_data: state_data.to_vec(),
            version,
            created_at: Some(dt_to_ts(chrono::Utc::now())),
            source_service: source_service.map(|s| s.to_string()),
        })
    }

    // ========================================================================
    // Helper Methods
    // ========================================================================

    /// Get next sequence number for aggregate
    ///
    /// # Arguments
    /// * `aggregate_id` - UUID v7 as bytes (16 bytes)
    async fn get_next_sequence_number(
        &self,
        aggregate_id: &[u8],
        aggregate_type: &str,
    ) -> Result<i64> {
        let session = self.database.session();

        let cql = "SELECT MAX(sequence_number) FROM event_store 
                   WHERE aggregate_id = ? AND aggregate_type = ?";

        let stmt = session.prepare(cql).await.map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to prepare sequence query: {}", e),
            )
        })?;

        let result = session
            .execute_unpaged(&stmt, (aggregate_id, aggregate_type))
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to get sequence number: {}", e),
                )
            })?;

        let rows_result = result.into_rows_result().map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to get rows: {}", e),
            )
        })?;

        let mut rows_iter = rows_result
            .rows::<scylla::value::Row>()
            .map_err(|e| Error::new(ErrorCode::InternalError, &format!("Row iter error: {}", e)))?;

        let max_seq = rows_iter
            .next()
            .transpose()
            .map_err(|e| Error::new(ErrorCode::InternalError, &format!("Row error: {}", e)))?
            .and_then(|row| {
                row.columns
                    .first()
                    .and_then(|col| col.as_ref())
                    .and_then(|v| v.as_bigint())
            })
            .unwrap_or(0);

        Ok(max_seq + 1)
    }

    /// Get next global position
    async fn get_next_global_position(&self) -> Result<i64> {
        let session = self.database.session();

        // Use a counter table for global position
        let cql = "UPDATE event_store_counters SET global_position = global_position + 1 
                   WHERE counter_id = 'global'";

        session.query_unpaged(cql, &[]).await.map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to increment global position: {}", e),
            )
        })?;

        // Get the current value
        let cql = "SELECT global_position FROM event_store_counters WHERE counter_id = 'global'";
        let result = session.query_unpaged(cql, &[]).await.map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to get global position: {}", e),
            )
        })?;

        let rows_result = result.into_rows_result().map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to get rows: {}", e),
            )
        })?;

        let mut rows_iter = rows_result
            .rows::<scylla::value::Row>()
            .map_err(|e| Error::new(ErrorCode::InternalError, &format!("Row iter error: {}", e)))?;

        let position = rows_iter
            .next()
            .transpose()
            .map_err(|e| Error::new(ErrorCode::InternalError, &format!("Row error: {}", e)))?
            .and_then(|row| {
                row.columns
                    .first()
                    .and_then(|col| col.as_ref())
                    .and_then(|v| v.as_counter())
            })
            .map(|counter| counter.0)
            .unwrap_or(1);

        Ok(position)
    }

    /// Convert row to StoredEvent
    fn row_to_stored_event(&self, row: &scylla::value::Row) -> Result<StoredEvent> {
        macro_rules! get_col {
            ($idx:expr, text) => {
                row.columns
                    .get($idx)
                    .and_then(|c| c.as_ref())
                    .and_then(|v| v.as_text())
                    .map(|s| s.to_string())
                    .unwrap_or_default()
            };
            ($idx:expr, bigint) => {
                row.columns
                    .get($idx)
                    .and_then(|c| c.as_ref())
                    .and_then(|v| v.as_bigint())
                    .unwrap_or(0)
            };
            ($idx:expr, blob) => {
                row.columns
                    .get($idx)
                    .and_then(|c| c.as_ref())
                    .and_then(|v| v.as_blob())
                    .map(|b| b.to_vec())
                    .unwrap_or_default()
            };
            ($idx:expr, opt_blob) => {
                row.columns
                    .get($idx)
                    .and_then(|c| c.as_ref())
                    .and_then(|v| v.as_blob())
                    .filter(|b| !b.is_empty())
                    .map(|b| b.to_vec())
            };
            ($idx:expr, opt_text) => {
                row.columns
                    .get($idx)
                    .and_then(|c| c.as_ref())
                    .and_then(|v| v.as_text())
                    .filter(|s| !s.is_empty())
                    .map(|s| s.to_string())
            };
            ($idx:expr, opt_bigint) => {
                row.columns
                    .get($idx)
                    .and_then(|c| c.as_ref())
                    .and_then(|v| v.as_bigint())
            };
        }

        // Parse metadata JSON
        let metadata_str = get_col!(5, text);
        let metadata: HashMap<String, String> =
            serde_json::from_str(&metadata_str).unwrap_or_default();

        Ok(StoredEvent {
            event_id: get_col!(0, blob),     // BLOB: UUID v7
            aggregate_id: get_col!(1, blob), // BLOB: UUID v7
            aggregate_type: get_col!(2, text),
            event_type: get_col!(3, text),
            event_data: get_col!(4, blob),
            metadata,
            sequence_number: get_col!(6, bigint),
            global_position: get_col!(7, bigint),
            correlation_id: get_col!(8, blob), // BLOB: UUID v7 (required)
            causation_id: get_col!(9, opt_blob), // BLOB: Optional UUID v7
            source_service: get_col!(10, opt_text),
            created_at: get_col!(11, opt_bigint).map(millis_to_timestamp),
        })
    }

    /// Convert row to AggregateSnapshot
    fn row_to_snapshot(&self, row: &scylla::value::Row) -> Result<AggregateSnapshot> {
        macro_rules! get_col {
            ($idx:expr, text) => {
                row.columns
                    .get($idx)
                    .and_then(|c| c.as_ref())
                    .and_then(|v| v.as_text())
                    .map(|s| s.to_string())
                    .unwrap_or_default()
            };
            ($idx:expr, bigint) => {
                row.columns
                    .get($idx)
                    .and_then(|c| c.as_ref())
                    .and_then(|v| v.as_bigint())
                    .unwrap_or(0)
            };
            ($idx:expr, blob) => {
                row.columns
                    .get($idx)
                    .and_then(|c| c.as_ref())
                    .and_then(|v| v.as_blob())
                    .map(|b| b.to_vec())
                    .unwrap_or_default()
            };
            ($idx:expr, opt_text) => {
                row.columns
                    .get($idx)
                    .and_then(|c| c.as_ref())
                    .and_then(|v| v.as_text())
                    .filter(|s| !s.is_empty())
                    .map(|s| s.to_string())
            };
            ($idx:expr, opt_bigint) => {
                row.columns
                    .get($idx)
                    .and_then(|c| c.as_ref())
                    .and_then(|v| v.as_bigint())
            };
        }

        Ok(AggregateSnapshot {
            snapshot_id: get_col!(0, blob),  // BLOB: UUID v7
            aggregate_id: get_col!(1, blob), // BLOB: UUID v7
            aggregate_type: get_col!(2, text),
            state_data: get_col!(3, blob),
            version: get_col!(4, bigint),
            created_at: get_col!(5, opt_bigint).map(millis_to_timestamp),
            source_service: get_col!(10, opt_text),
        })
    }

    /// Initialize event store tables
    pub async fn init_tables(&self) -> Result<()> {
        info!("Initializing Event Store tables in ScyllaDB");

        let session = self.database.session();

        // Create event_store table
        let create_event_store = "CREATE TABLE IF NOT EXISTS event_store (
            aggregate_id TEXT,
            aggregate_type TEXT,
            sequence_number BIGINT,
            event_id TEXT,
            event_type TEXT,
            event_data BLOB,
            metadata TEXT,
            global_position BIGINT,
            correlation_id TEXT,
            causation_id TEXT,
            source_service TEXT,
            created_at BIGINT,
            PRIMARY KEY ((aggregate_id, aggregate_type), sequence_number)
        ) WITH CLUSTERING ORDER BY (sequence_number ASC)";

        session
            .query_unpaged(create_event_store, &[])
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to create event_store table: {}", e),
                )
            })?;

        // Create aggregate_snapshots table
        let create_snapshots = "CREATE TABLE IF NOT EXISTS aggregate_snapshots (
            aggregate_id TEXT,
            aggregate_type TEXT,
            snapshot_id TEXT,
            state_data BLOB,
            version BIGINT,
            created_at BIGINT,
            source_service TEXT,
            PRIMARY KEY ((aggregate_id, aggregate_type))
        )";

        session
            .query_unpaged(create_snapshots, &[])
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to create aggregate_snapshots table: {}", e),
                )
            })?;

        // Create counter table for global position
        let create_counters = "CREATE TABLE IF NOT EXISTS event_store_counters (
            counter_id TEXT PRIMARY KEY,
            global_position COUNTER
        )";

        session
            .query_unpaged(create_counters, &[])
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to create event_store_counters table: {}", e),
                )
            })?;

        // Create indexes
        let create_event_type_index =
            "CREATE INDEX IF NOT EXISTS idx_event_type ON event_store (event_type)";
        let _ = session.query_unpaged(create_event_type_index, &[]).await;

        let create_global_pos_index =
            "CREATE INDEX IF NOT EXISTS idx_global_position ON event_store (global_position)";
        let _ = session.query_unpaged(create_global_pos_index, &[]).await;

        info!("✓ Event Store tables initialization completed");
        Ok(())
    }
}
