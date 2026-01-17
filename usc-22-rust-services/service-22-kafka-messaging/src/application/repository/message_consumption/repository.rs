//! Message Consumption Repository
//!
//! Data access layer for message consumption operations.
//! Uses Kafka consumer for message consumption and ScyllaDB for DLQ persistence.
//!
//! ## UUID v7 Storage
//! All UUID fields (correlation_id, schema_id, dlq_message_id) are stored as BLOB
//! (16 bytes) in ScyllaDB for optimal performance.

use rdkafka::Message;
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, info};

use crate::application::models::message_consumption::*;
use crate::infrastructure::{
    generate_uuid_v7_bytes, millis_to_timestamp, prost_timestamp_to_millis, uuid_string_to_bytes,
    Error, ErrorCode, KafkaAdmin, KafkaConsumer, Result, ScyllaDBPool,
};

/// Message Consumption Repository
pub struct MessageConsumptionRepository {
    /// Kafka brokers string for creating consumers
    brokers: String,
}

impl MessageConsumptionRepository {
    /// Create new message consumption repository
    pub fn new(brokers: String) -> Self {
        Self { brokers }
    }

    /// Subscribe to topic and return message stream
    ///
    /// Creates a new consumer for this subscription and returns a stream of messages.
    /// Each subscription gets its own consumer instance to avoid conflicts.
    pub async fn subscribe(
        &self,
        request: &SubscribeRequest,
    ) -> Result<impl tokio_stream::Stream<Item = Result<ConsumedMessage>>> {
        use tokio::sync::mpsc;
        use tokio_stream::wrappers::ReceiverStream;

        request.validate()?;
        self.ensure_topic_exists(&request.topic).await?;

        // Create a new consumer for this subscription
        // Each subscription needs its own consumer with the specified consumer_group
        let consumer = KafkaConsumer::new(&self.brokers, &request.consumer_group).map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to create consumer: {}", e),
            )
        })?;

        // Subscribe to topic
        consumer.subscribe(&[&request.topic]).map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to subscribe: {}", e),
            )
        })?;

        // Wrap consumer in Arc to share ownership
        // We need to keep the Arc alive for the lifetime of the stream
        let consumer_arc = std::sync::Arc::new(consumer);

        // Create channel for streaming messages
        let (tx, rx) = mpsc::channel(128);

        // Spawn task to consume messages and send to channel
        let max_messages = request.max_messages as usize;
        let timeout_ms = request.timeout_ms;
        let poll_timeout = Duration::from_millis(100); // Short poll timeout
        let total_timeout = Duration::from_millis(timeout_ms as u64); // Total stream timeout
        let auto_commit = request.auto_commit;
        let topic = request.topic.clone();
        let consumer_group = request.consumer_group.clone();

        // Move consumer_arc into closure
        // We'll get the stream consumer reference inside the closure
        // to ensure the Arc stays alive for the lifetime of the stream
        let consumer_arc_for_task = consumer_arc.clone();
        tokio::spawn(async move {
            // Get stream consumer reference inside the closure
            // This borrows from consumer_arc_for_task which we moved into the closure
            let stream_consumer = consumer_arc_for_task.as_stream();
            let mut message_count = 0;
            let mut last_committed_offset: Option<(String, i32, i64)> = None;

            // Track overall stream timeout
            let stream_start = tokio::time::Instant::now();
            let mut last_message_time = stream_start;

            loop {
                // Check max_messages limit
                if message_count >= max_messages {
                    tracing::debug!(
                        topic = %topic,
                        consumer_group = %consumer_group,
                        message_count,
                        "Reached max_messages limit, stopping stream"
                    );
                    break;
                }

                // Check if total timeout has been reached since last message
                if last_message_time.elapsed() >= total_timeout {
                    tracing::debug!(
                        topic = %topic,
                        consumer_group = %consumer_group,
                        message_count,
                        timeout_ms,
                        "Stream timeout reached, stopping stream"
                    );
                    break;
                }

                // Poll for messages with short timeout
                match tokio::time::timeout(poll_timeout, stream_consumer.recv()).await {
                    Ok(Ok(borrowed_message)) => {
                        // Reset timeout on successful message
                        last_message_time = tokio::time::Instant::now();
                        // Extract message data
                        let topic_name = borrowed_message.topic().to_string();
                        let topic_name_for_commit = topic_name.clone(); // Clone for commit tracking
                        let partition = borrowed_message.partition();
                        // Extract offset - BorrowedMessage::offset() returns i64 directly
                        // Note: Message::offset() returns i64, not &Offset
                        // TopicPartition::offset() returns &Offset (different API)
                        let offset_value: i64 = borrowed_message.offset();
                        let key = borrowed_message
                            .key()
                            .map(|k| String::from_utf8_lossy(k).to_string());
                        let payload = borrowed_message
                            .payload()
                            .map(|p| p.to_vec())
                            .unwrap_or_default();

                        // Extract headers
                        let mut headers = std::collections::HashMap::new();
                        if let Some(header_map) = borrowed_message.headers() {
                            // Iterate over headers using iter() method
                            // Headers trait provides iter() which returns HeadersIter
                            // HeadersIter yields Header directly (not Option<Header>)
                            use rdkafka::message::Headers;
                            for header in header_map.iter() {
                                // header.key is &str, header.value is Option<&[u8]>
                                let key = header.key.to_string();
                                if let Some(value) = header.value {
                                    headers.insert(key, String::from_utf8_lossy(value).to_string());
                                }
                            }
                        }

                        // Extract timestamp - convert to prost Timestamp
                        let timestamp = borrowed_message
                            .timestamp()
                            .to_millis()
                            .map(millis_to_timestamp);

                        // Extract correlation_id and other metadata from headers
                        // Convert UUID strings to bytes for domain model
                        let correlation_id = headers
                            .get("correlation_id")
                            .map(|s| uuid_string_to_bytes(s))
                            .filter(|v| !v.is_empty())
                            .unwrap_or_else(generate_uuid_v7_bytes);
                        let source_service = headers.get("source_service").cloned();
                        let event_type = headers.get("event_type").cloned();
                        let event_version = headers.get("event_version").cloned();
                        let schema_id = headers
                            .get("schema_id")
                            .map(|s| uuid_string_to_bytes(s))
                            .filter(|v| !v.is_empty());
                        let is_redelivery = headers
                            .get("is_redelivery")
                            .and_then(|v| v.parse::<bool>().ok())
                            .unwrap_or(false);
                        let delivery_attempt = headers
                            .get("delivery_attempt")
                            .and_then(|v| v.parse::<i32>().ok())
                            .unwrap_or(1);

                        // Create ConsumedMessage
                        let consumed_message = ConsumedMessage {
                            topic: topic_name,
                            partition,
                            offset: offset_value,
                            key,
                            value: payload,
                            headers,
                            timestamp,
                            correlation_id,
                            source_service,
                            event_type,
                            event_version,
                            schema_id,
                            is_redelivery,
                            delivery_attempt,
                        };

                        // Send message to channel
                        if tx.send(Ok(consumed_message)).await.is_err() {
                            tracing::debug!("Receiver dropped, stopping stream");
                            break;
                        }

                        message_count += 1;

                        // Track last committed offset for auto-commit
                        if auto_commit {
                            last_committed_offset =
                                Some((topic_name_for_commit, partition, offset_value));
                        }
                    }
                    Ok(Err(e)) => {
                        tracing::warn!(
                            topic = %topic,
                            error = %e,
                            "Error polling Kafka consumer"
                        );
                        // Continue polling despite errors, but respect timeout
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                    Err(_) => {
                        // Poll timeout (100ms) - continue polling but respect total timeout
                        // The timeout check at the top of the loop will terminate if needed
                        continue;
                    }
                }
            }

            // Auto-commit last offset if enabled
            // Note: Consumer is moved into the closure, so we can't commit here
            // Auto-commit is handled by Kafka consumer's enable.auto.commit setting
            if auto_commit && last_committed_offset.is_some() {
                tracing::debug!(
                    topic = %topic,
                    consumer_group = %consumer_group,
                    "Auto-commit enabled, offsets will be committed by Kafka consumer"
                );
            }

            tracing::debug!(
                topic = %topic,
                consumer_group = %consumer_group,
                message_count,
                "Message consumption stream ended"
            );
        });

        Ok(ReceiverStream::new(rx))
    }

    /// Commit offset
    ///
    /// Commits consumer offset to Kafka broker for the specified topic and partition.
    /// Uses KafkaConsumer to commit offsets with retry logic.
    ///
    /// Note: The offset should be the offset where consumption will resume,
    /// i.e., the last processed offset + 1.
    pub async fn commit_offset(&self, request: &CommitOffsetRequest) -> Result<()> {
        // Validate request
        request.validate()?;
        self.ensure_topic_exists(&request.topic).await?;

        // Create a temporary consumer for this consumer_group to commit offset
        let consumer = KafkaConsumer::new(&self.brokers, &request.consumer_group).map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to create consumer: {}", e),
            )
        })?;

        // Commit offset via KafkaConsumer with retry logic
        // Retry up to 3 times with exponential backoff
        let max_retries = 3;
        let mut last_error = None;

        for attempt in 0..max_retries {
            match consumer.commit_offsets(&request.topic, request.partition, request.offset) {
                Ok(_) => {
                    // Success - offset committed
                    return Ok(());
                }
                Err(e) => {
                    last_error = Some(e);

                    // If this is not the last attempt, wait before retrying
                    if attempt < max_retries - 1 {
                        // Exponential backoff: 100ms, 200ms, 400ms
                        let delay_ms = 100 * (1 << attempt);
                        tokio::time::sleep(tokio::time::Duration::from_millis(delay_ms)).await;
                    }
                }
            }
        }

        // All retries failed
        let error_msg = last_error
            .map(|e| {
                format!(
                    "Failed to commit offset after {} retries: {}",
                    max_retries, e
                )
            })
            .unwrap_or_else(|| "Unknown error during offset commit".to_string());

        Err(Error::new(ErrorCode::InternalError, &error_msg))
    }

    async fn ensure_topic_exists(&self, topic: &str) -> Result<()> {
        let admin = KafkaAdmin::new(&self.brokers).map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to initialize Kafka admin: {}", e),
            )
        })?;

        // Create topic (KafkaAdmin handles "topic already exists" gracefully)
        admin.create_topic(topic, 1, 1).await.map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to ensure topic {} exists: {}", topic, e),
            )
        })?;

        // Wait a bit for topic to be ready after creation
        // This ensures topic metadata is propagated and ready for operations
        tokio::time::sleep(Duration::from_millis(500)).await;

        Ok(())
    }
}

// ============================================================================
// Dead Letter Queue (DLQ) Message Repository
// ============================================================================

/// DLQ Message Repository for ScyllaDB persistence
pub struct DLQMessageRepository {
    #[allow(dead_code)] // Used via TODO implementations
    database: Arc<ScyllaDBPool>,
}

impl DLQMessageRepository {
    /// Create new DLQ message repository
    pub fn new(database: Arc<ScyllaDBPool>) -> Self {
        Self { database }
    }

    /// Store a DLQ message in ScyllaDB
    pub async fn store(&self, message: &DeadLetterQueueMessage) -> Result<()> {
        debug!(dlq_message_id = ?message.dlq_message_id, "Storing DLQ message");

        let cql = "INSERT INTO dlq_messages (dlq_message_id, original_topic, original_partition, \
                    original_offset, message_key, message_payload, error_reason, error_code, \
                    source_service, correlation_id, retry_count, next_retry_at, created_at, \
                    last_attempt_at, status) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

        let session = self.database.session();
        let stmt = session.prepare(cql).await.map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to prepare DLQ insert statement: {}", e),
            )
        })?;

        // Convert prost Timestamp to milliseconds for ScyllaDB timestamp
        let next_retry_ms = message
            .next_retry_at
            .map(|ts| prost_timestamp_to_millis(&ts));
        let created_ms = message.created_at.map(|ts| prost_timestamp_to_millis(&ts));
        let last_attempt_ms = message
            .last_attempt_at
            .map(|ts| prost_timestamp_to_millis(&ts));

        session
            .execute_unpaged(
                &stmt,
                (
                    message.dlq_message_id.as_slice(),
                    message.original_topic.clone(),
                    message.original_partition,
                    message.original_offset,
                    message.message_key.clone(),
                    message.message_payload.clone(),
                    message.error_reason.clone(),
                    message.error_code.clone(),
                    message.source_service.clone(),
                    message.correlation_id.as_slice(),
                    message.retry_count,
                    next_retry_ms,
                    created_ms,
                    last_attempt_ms,
                    message.status,
                ),
            )
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to store DLQ message: {}", e),
                )
            })?;

        info!(dlq_message_id = ?message.dlq_message_id, "✓ DLQ message stored");
        Ok(())
    }

    /// Get a DLQ message by ID
    ///
    /// # Arguments
    /// * `dlq_message_id` - UUID v7 as bytes (16 bytes)
    pub async fn get(&self, dlq_message_id: &[u8]) -> Result<Option<DeadLetterQueueMessage>> {
        debug!(dlq_message_id = ?dlq_message_id, "Fetching DLQ message");

        let session = self.database.session();
        let cql = "SELECT dlq_message_id, original_topic, original_partition, original_offset, \
                   message_key, message_payload, error_reason, error_code, source_service, \
                   correlation_id, retry_count, next_retry_at, created_at, last_attempt_at, status \
                   FROM dlq_messages WHERE dlq_message_id = ?";

        let prepared = session.prepare(cql).await.map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to prepare DLQ select statement: {}", e),
            )
        })?;

        let result = session
            .execute_unpaged(&prepared, (dlq_message_id,))
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to fetch DLQ message: {}", e),
                )
            })?;

        let rows_result = result.into_rows_result().map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to get rows: {}", e),
            )
        })?;

        let mut rows_iter = rows_result.rows::<scylla::value::Row>().map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to iterate rows: {}", e),
            )
        })?;

        match rows_iter.next() {
            Some(Ok(row)) => {
                let message = from_row_to_dlq_message(&row)?;
                Ok(Some(message))
            }
            Some(Err(e)) => Err(Error::new(
                ErrorCode::InternalError,
                &format!("Row error: {}", e),
            )),
            None => Ok(None),
        }
    }

    /// Update DLQ message retry count
    ///
    /// # Arguments
    /// * `dlq_message_id` - UUID v7 as bytes (16 bytes)
    /// * `retry_count` - New retry count value
    pub async fn update_retry_count(&self, dlq_message_id: &[u8], retry_count: i32) -> Result<()> {
        debug!(dlq_message_id = ?dlq_message_id, retry_count = %retry_count, "Updating retry");

        let session = self.database.session();
        let cql =
            "UPDATE dlq_messages SET retry_count = ?, last_attempt_at = ? WHERE dlq_message_id = ?";

        let stmt = session.prepare(cql).await.map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to prepare DLQ update statement: {}", e),
            )
        })?;

        let now_ms = chrono::Utc::now().timestamp_millis();
        session
            .execute_unpaged(&stmt, (retry_count, now_ms, dlq_message_id))
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to update DLQ retry count: {}", e),
                )
            })?;

        debug!(dlq_message_id = ?dlq_message_id, "✓ DLQ retry count updated");
        Ok(())
    }

    /// Update DLQ message status
    ///
    /// # Arguments
    /// * `dlq_message_id` - UUID v7 as bytes (16 bytes)
    /// * `status` - New status value (0=pending, 1=retrying, 2=failed, 3=resolved)
    pub async fn update_status(&self, dlq_message_id: &[u8], status: i32) -> Result<()> {
        debug!(dlq_message_id = ?dlq_message_id, status = %status, "Updating status");

        let session = self.database.session();
        let cql =
            "UPDATE dlq_messages SET status = ?, last_attempt_at = ? WHERE dlq_message_id = ?";

        let stmt = session.prepare(cql).await.map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to prepare DLQ status update statement: {}", e),
            )
        })?;

        let now_ms = chrono::Utc::now().timestamp_millis();
        session
            .execute_unpaged(&stmt, (status, now_ms, dlq_message_id))
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to update DLQ status: {}", e),
                )
            })?;

        debug!(dlq_message_id = ?dlq_message_id, "✓ DLQ status updated");
        Ok(())
    }

    /// List DLQ messages for a topic with pagination (cursor-based)
    pub async fn list_by_topic(
        &self,
        topic: &str,
        page_size: i32,
        _page_token: Option<&str>,
    ) -> Result<(Vec<DeadLetterQueueMessage>, Option<String>)> {
        debug!(topic = %topic, page_size = %page_size, "Listing DLQ messages");

        let session = self.database.session();
        let cql = "SELECT dlq_message_id, original_topic, original_partition, original_offset, \
                   message_key, message_payload, error_reason, error_code, source_service, \
                   correlation_id, retry_count, next_retry_at, created_at, last_attempt_at, status \
                   FROM dlq_messages WHERE original_topic = ? LIMIT ?";

        let prepared = session.prepare(cql).await.map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to prepare DLQ list statement: {}", e),
            )
        })?;

        // Query for page_size + 1 to detect if there are more results
        let result = session
            .execute_unpaged(&prepared, (topic, page_size + 1))
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to list DLQ messages: {}", e),
                )
            })?;

        let rows_result = result.into_rows_result().map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to get rows: {}", e),
            )
        })?;

        let rows_iter = rows_result.rows::<scylla::value::Row>().map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to iterate rows: {}", e),
            )
        })?;

        let mut messages = Vec::new();
        let mut next_token: Option<String> = None;

        for row_result in rows_iter {
            let row = row_result
                .map_err(|e| Error::new(ErrorCode::InternalError, &format!("Row error: {}", e)))?;

            // Check if we've exceeded page size (for pagination indicator)
            if messages.len() >= page_size as usize {
                // This row indicates there are more results
                // Extract created_at to use as next token (cursor)
                if let Some(ts) = row
                    .columns
                    .get(12)
                    .and_then(|c| c.as_ref())
                    .and_then(|val| val.as_bigint())
                {
                    next_token = Some(format!("{}", ts));
                }
                break;
            }

            let message = from_row_to_dlq_message(&row)?;
            messages.push(message);
        }

        debug!(topic = %topic, count = %messages.len(), has_more = %next_token.is_some(), "✓ DLQ messages listed");
        Ok((messages, next_token))
    }

    /// Count DLQ messages for a topic
    pub async fn count_by_topic(&self, topic: &str) -> Result<i32> {
        debug!(topic = %topic, "Counting DLQ messages");

        let session = self.database.session();
        let cql = "SELECT COUNT(*) FROM dlq_messages WHERE original_topic = ?";

        let prepared = session.prepare(cql).await.map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to prepare DLQ count statement: {}", e),
            )
        })?;

        let result = session
            .execute_unpaged(&prepared, (topic,))
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to count DLQ messages: {}", e),
                )
            })?;

        let rows_result = result.into_rows_result().map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to get rows: {}", e),
            )
        })?;

        let mut rows_iter = rows_result.rows::<scylla::value::Row>().map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to iterate rows: {}", e),
            )
        })?;

        let count = rows_iter
            .next()
            .transpose()
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to get row: {}", e),
                )
            })?
            .map(|row| {
                row.columns
                    .first()
                    .and_then(|col| col.as_ref())
                    .and_then(|val| val.as_bigint())
                    .map(|cnt| cnt as i32)
                    .unwrap_or(0)
            })
            .unwrap_or(0);

        debug!(topic = %topic, count = %count, "✓ DLQ message count retrieved");
        Ok(count)
    }

    /// Delete resolved DLQ message
    ///
    /// # Arguments
    /// * `dlq_message_id` - UUID v7 as bytes (16 bytes)
    pub async fn delete(&self, dlq_message_id: &[u8]) -> Result<()> {
        debug!(dlq_message_id = ?dlq_message_id, "Deleting DLQ message");

        let session = self.database.session();
        let cql = "DELETE FROM dlq_messages WHERE dlq_message_id = ?";

        let stmt = session.prepare(cql).await.map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to prepare DLQ delete statement: {}", e),
            )
        })?;

        session
            .execute_unpaged(&stmt, (dlq_message_id,))
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to delete DLQ message: {}", e),
                )
            })?;

        debug!(dlq_message_id = ?dlq_message_id, "✓ DLQ message deleted");
        Ok(())
    }

    /// Get DLQ messages by status (requires secondary index on status column)
    pub async fn get_by_status(
        &self,
        status: i32,
        limit: i32,
    ) -> Result<Vec<DeadLetterQueueMessage>> {
        debug!(status = %status, limit = %limit, "Getting DLQ messages by status");

        let session = self.database.session();
        let cql = "SELECT dlq_message_id, original_topic, original_partition, original_offset, \
                   message_key, message_payload, error_reason, error_code, source_service, \
                   correlation_id, retry_count, next_retry_at, created_at, last_attempt_at, status \
                   FROM dlq_messages WHERE status = ? LIMIT ?";

        let prepared = session.prepare(cql).await.map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to prepare DLQ status query statement: {}", e),
            )
        })?;

        let result = session
            .execute_unpaged(&prepared, (status, limit))
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to get DLQ messages by status: {}", e),
                )
            })?;

        let rows_result = result.into_rows_result().map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to get rows: {}", e),
            )
        })?;

        let rows_iter = rows_result.rows::<scylla::value::Row>().map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to iterate rows: {}", e),
            )
        })?;

        let mut messages = Vec::new();
        for row_result in rows_iter {
            let row = row_result
                .map_err(|e| Error::new(ErrorCode::InternalError, &format!("Row error: {}", e)))?;
            let message = from_row_to_dlq_message(&row)?;
            messages.push(message);
        }

        debug!(status = %status, count = %messages.len(), "✓ DLQ messages by status retrieved");
        Ok(messages)
    }

    /// Initialize DLQ tables in ScyllaDB (one-time setup)
    pub async fn init_tables(&self) -> Result<()> {
        info!("Initializing DLQ tables in ScyllaDB");

        let session = self.database.session();

        // Create main DLQ table
        let create_table_cql = "CREATE TABLE IF NOT EXISTS dlq_messages (
            dlq_message_id BLOB PRIMARY KEY,
            original_topic TEXT,
            original_partition INT,
            original_offset BIGINT,
            message_key TEXT,
            message_payload BLOB,
            error_reason TEXT,
            error_code TEXT,
            source_service TEXT,
            correlation_id BLOB,
            retry_count INT,
            next_retry_at BIGINT,
            created_at BIGINT,
            last_attempt_at BIGINT,
            status INT
        ) WITH default_time_to_live = 2592000";

        session
            .query_unpaged(create_table_cql, &[])
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to create DLQ table: {}", e),
                )
            })?;

        // Create indexes
        let create_topic_index =
            "CREATE INDEX IF NOT EXISTS idx_dlq_original_topic ON dlq_messages (original_topic)";
        let _ = session.query_unpaged(create_topic_index, &[]).await; // Ignore if already exists

        let create_status_index =
            "CREATE INDEX IF NOT EXISTS idx_dlq_status ON dlq_messages (status)";
        let _ = session.query_unpaged(create_status_index, &[]).await; // Ignore if already exists

        info!("✓ DLQ tables initialization completed");
        Ok(())
    }
}

// Helper Functions
// ═══════════════════════════════════════════════════════════════════════════

/// Deserialize ScyllaDB Row to DeadLetterQueueMessage
/// Expected column order: (dlq_message_id, original_topic, original_partition, original_offset,
///                        message_key, message_payload, error_reason, error_code, source_service,
///                        correlation_id, retry_count, next_retry_at, created_at, last_attempt_at, status)
fn from_row_to_dlq_message(row: &scylla::value::Row) -> Result<DeadLetterQueueMessage> {
    // Helper to extract column values using simple pattern matching
    macro_rules! get_col {
        ($idx:expr, text) => {
            row.columns
                .get($idx)
                .and_then(|c| c.as_ref())
                .and_then(|v| v.as_text())
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::InternalError,
                        &format!("Missing/invalid column at index {}", $idx),
                    )
                })?
        };
        ($idx:expr, int) => {
            row.columns
                .get($idx)
                .and_then(|c| c.as_ref())
                .and_then(|v| v.as_int())
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::InternalError,
                        &format!("Missing/invalid column at index {}", $idx),
                    )
                })?
        };
        ($idx:expr, bigint) => {
            row.columns
                .get($idx)
                .and_then(|c| c.as_ref())
                .and_then(|v| v.as_bigint())
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::InternalError,
                        &format!("Missing/invalid column at index {}", $idx),
                    )
                })?
        };
        ($idx:expr, bytes) => {
            // BLOB values stored as Vec<u8>
            row.columns
                .get($idx)
                .and_then(|c| c.as_ref())
                .and_then(|v| v.as_blob())
                .map(|b| b.to_vec())
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::InternalError,
                        &format!("Missing/invalid column at index {}", $idx),
                    )
                })?
        };
        ($idx:expr, blob) => {
            // BLOB column - read as bytes for UUID v7
            row.columns
                .get($idx)
                .and_then(|c| c.as_ref())
                .and_then(|v| v.as_blob())
                .map(|b| b.to_vec())
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::InternalError,
                        &format!("Missing/invalid BLOB column at index {}", $idx),
                    )
                })?
        };
        ($idx:expr, opt_text) => {
            row.columns
                .get($idx)
                .and_then(|c| c.as_ref())
                .and_then(|v| v.as_text())
                .map(String::from)
        };
        ($idx:expr, opt_blob) => {
            row.columns
                .get($idx)
                .and_then(|c| c.as_ref())
                .and_then(|v| v.as_blob())
                .map(|b| b.to_vec())
        };
        ($idx:expr, opt_bigint) => {
            row.columns
                .get($idx)
                .and_then(|c| c.as_ref())
                .and_then(|v| v.as_bigint())
        };
    }

    Ok(DeadLetterQueueMessage {
        dlq_message_id: get_col!(0, blob),
        original_topic: get_col!(1, text).to_string(),
        original_partition: get_col!(2, int),
        original_offset: get_col!(3, bigint),
        message_key: get_col!(4, opt_text),
        message_payload: get_col!(5, bytes),
        error_reason: get_col!(6, text).to_string(),
        error_code: get_col!(7, opt_text),
        source_service: get_col!(8, opt_text),
        correlation_id: get_col!(9, blob),
        retry_count: get_col!(10, int),
        next_retry_at: get_col!(11, opt_bigint).map(millis_to_timestamp),
        created_at: get_col!(12, opt_bigint).map(millis_to_timestamp),
        last_attempt_at: get_col!(13, opt_bigint).map(millis_to_timestamp),
        status: get_col!(14, int),
    })
}
