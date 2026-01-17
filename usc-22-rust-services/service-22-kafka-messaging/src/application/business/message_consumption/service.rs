//! Message Consumption Service
//!
//! Business logic for message consumption operations.

// External crates
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{debug, error, info, warn};

// Crate modules
use crate::application::{
    models::message_consumption::*,
    repository::{DLQMessageRepository, MessageConsumptionRepository},
};
use crate::infrastructure::{
    dt_to_ts, ensure_correlation_id, generate_uuid_v7_bytes, kafka_consume_failed,
    kafka_publish_failed, Error, ErrorCode, KafkaProducer, MetricsRegistry, Result, ScyllaDBPool,
};

const DLQ_MAX_RETRIES: i32 = 3;
const DLQ_INITIAL_BACKOFF_MS: u64 = 1000; // 1 second
const DLQ_MAX_BACKOFF_MS: u64 = 30000; // 30 seconds

/// Context for processing errors that need DLQ routing
pub struct ProcessingErrorContext {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub message_key: Option<String>,
    pub message_payload: Vec<u8>,
    pub error_reason: String,
    pub error_code: String,
    pub source_service: Option<String>,
    pub correlation_id: Option<Vec<u8>>,
}

/// Message Consumption Service
pub struct MessageConsumptionService {
    repository: Arc<MessageConsumptionRepository>,
    metrics: Arc<MetricsRegistry>,
    producer: Arc<KafkaProducer>,
    dlq_repository: Arc<DLQMessageRepository>,
}

impl MessageConsumptionService {
    /// Create new message consumption service
    pub fn new(
        repository: Arc<MessageConsumptionRepository>,
        metrics: Arc<MetricsRegistry>,
        producer: Arc<KafkaProducer>,
        database: Arc<ScyllaDBPool>,
    ) -> Self {
        let dlq_repository = Arc::new(DLQMessageRepository::new(database));
        Self {
            repository,
            metrics,
            producer,
            dlq_repository,
        }
    }

    /// Subscribe to topic
    pub async fn subscribe(
        &self,
        request: SubscribeRequest,
    ) -> Result<impl tokio_stream::Stream<Item = Result<ConsumedMessage>>> {
        let start = Instant::now();

        // 1. Correlation ID (check empty then generate)
        let correlation_id = ensure_correlation_id(&request.correlation_id);

        // Logging
        tracing::info!(
            correlation_id = ?correlation_id,
            topic = %request.topic,
            consumer_group = %request.consumer_group,
            "Subscribing to topic"
        );

        // Business validation
        request.validate()?;

        // Subscribe to topic and get message stream from repository
        let stream = self.repository.subscribe(&request).await?;

        // Metrics
        self.metrics
            .record_duration("message_consumption.subscribe", start.elapsed());
        self.metrics.increment_counter(
            "subscriptions_total",
            &[("topic", &request.topic), ("status", "success")],
        );

        // Return stream of ConsumedMessage
        Ok(stream)
    }

    /// Commit offset
    pub async fn commit_offset(&self, request: CommitOffsetRequest) -> Result<CommitOffsetData> {
        let start = Instant::now();

        // 1. Correlation ID (check empty then generate)
        let correlation_id = ensure_correlation_id(&request.correlation_id);

        // Logging
        tracing::info!(
            correlation_id = ?correlation_id,
            topic = %request.topic,
            partition = request.partition,
            offset = request.offset,
            "Committing offset"
        );

        // Business validation
        request.validate()?;

        // Commit offset via repository
        self.repository.commit_offset(&request).await?;

        // Metrics
        self.metrics
            .record_duration("message_consumption.commit_offset", start.elapsed());
        self.metrics.increment_counter(
            "offsets_committed_total",
            &[
                ("topic", &request.topic),
                ("partition", &request.partition.to_string()),
                ("status", "success"),
            ],
        );

        // Logging
        tracing::info!(
            correlation_id = ?correlation_id,
            "✓ Offset committed"
        );

        // Timestamp (chrono)
        let committed_at = Some(dt_to_ts(chrono::Utc::now()));

        Ok(CommitOffsetData {
            committed_offset: request.offset,
            committed_at,
        })
    }

    /// Handle a failed message by moving it to DLQ
    pub async fn handle_failed_message(
        &self,
        request: HandleFailedMessageRequest,
    ) -> Result<HandleFailedMessageData> {
        let start = Instant::now();

        // 1. Correlation ID (check empty then generate)
        let correlation_id = ensure_correlation_id(&request.correlation_id);

        info!(
            correlation_id = ?correlation_id,
            original_topic = %request.original_topic,
            error_code = ?request.error_code,
            "Handling failed message, moving to DLQ"
        );

        request.validate()?;

        let dlq_topic = format!("{}-dlq", request.original_topic);
        let dlq_message_id = generate_uuid_v7_bytes();

        // Timestamp (chrono)
        let timestamp = Some(dt_to_ts(chrono::Utc::now()));

        let dlq_message = DeadLetterQueueMessage {
            dlq_message_id: dlq_message_id.clone(),
            original_topic: request.original_topic.clone(),
            original_partition: request.original_partition,
            original_offset: request.original_offset,
            message_key: request.message_key.clone(),
            message_payload: request.message_payload.clone(),
            error_reason: request.error_reason.clone(),
            error_code: request.error_code.clone(),
            source_service: request.source_service.clone(),
            correlation_id: correlation_id.clone(),
            retry_count: 0,
            next_retry_at: None,
            created_at: timestamp,
            last_attempt_at: timestamp,
            status: 1, // failed status
        };

        // Publish to DLQ topic
        self.producer
            .publish(
                &dlq_topic,
                dlq_message.message_key.as_deref(),
                &dlq_message.message_payload,
            )
            .await
            .map_err(|e| {
                error!(
                    correlation_id = ?correlation_id,
                    dlq_topic = %dlq_topic,
                    error = %e,
                    "Failed to publish message to DLQ topic"
                );
                kafka_publish_failed(&dlq_topic, &correlation_id, e)
            })?;

        debug!(
            correlation_id = ?correlation_id,
            dlq_message_id = ?dlq_message_id,
            "DLQ message moved to topic"
        );

        self.metrics
            .record_duration("message_consumption.handle_failed_message", start.elapsed());
        self.metrics.increment_counter(
            "dlq_messages_total",
            &[
                ("topic", &request.original_topic),
                (
                    "error_code",
                    request.error_code.as_deref().unwrap_or("unknown"),
                ),
                ("status", "success"),
            ],
        );

        info!(
            correlation_id = ?correlation_id,
            dlq_message_id = ?dlq_message_id,
            "✓ Message moved to DLQ"
        );

        Ok(HandleFailedMessageData {
            dlq_message_id,
            dlq_topic,
            dlq_entry: Some(dlq_message),
        })
    }

    /// Retry a failed message from DLQ
    pub async fn retry_message(&self, request: RetryMessageRequest) -> Result<RetryMessageData> {
        let start = Instant::now();

        // 1. Correlation ID (check empty then generate)
        let correlation_id = ensure_correlation_id(&request.correlation_id);

        info!(
            correlation_id = ?correlation_id,
            dlq_message_id = ?request.dlq_message_id,
            "Retrying DLQ message"
        );

        request.validate()?;

        // Fetch DLQ message from ScyllaDB repository
        let mut dlq_message = self
            .get_dlq_message(&request.dlq_message_id)
            .await?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NotFound,
                    &format!("DLQ message not found: {:?}", request.dlq_message_id),
                )
            })?;

        if dlq_message.retry_count >= DLQ_MAX_RETRIES {
            warn!(
                correlation_id = ?correlation_id,
                dlq_message_id = ?request.dlq_message_id,
                "Max retries reached for DLQ message"
            );
            return Err(kafka_consume_failed(
                &dlq_message.original_topic,
                &correlation_id,
                "Max retries reached for this message",
            ));
        }

        let next_retry_delay_ms =
            DLQ_INITIAL_BACKOFF_MS * 2_u64.pow(dlq_message.retry_count as u32);
        let next_retry_delay_ms = next_retry_delay_ms.min(DLQ_MAX_BACKOFF_MS);

        let next_retry_timestamp = std::time::SystemTime::now()
            .checked_add(Duration::from_millis(next_retry_delay_ms))
            .ok_or_else(|| Error::Internal("Time overflow".to_string()))?;

        let next_retry_duration = next_retry_timestamp
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap();

        let next_retry_at =
            dt_to_ts(chrono::Utc::now() + chrono::Duration::from_std(next_retry_duration).unwrap());

        dlq_message.next_retry_at = Some(next_retry_at);
        dlq_message.retry_count += 1;

        // Timestamp (chrono)
        dlq_message.last_attempt_at = Some(dt_to_ts(chrono::Utc::now()));
        dlq_message.status = 2; // retrying status

        self.producer
            .publish(
                &dlq_message.original_topic,
                dlq_message.message_key.as_deref(),
                &dlq_message.message_payload,
            )
            .await
            .map_err(|e| {
                error!(
                    correlation_id = ?correlation_id,
                    original_topic = %dlq_message.original_topic,
                    error = %e,
                    "Failed to re-publish message"
                );
                kafka_publish_failed(&dlq_message.original_topic, &correlation_id, e)
            })?;

        self.update_dlq_message_retry(&request.dlq_message_id, dlq_message.retry_count)
            .await?;

        self.metrics
            .record_duration("message_consumption.retry_message", start.elapsed());
        self.metrics.increment_counter(
            "dlq_retries_total",
            &[
                ("topic", &dlq_message.original_topic),
                ("retry_count", &dlq_message.retry_count.to_string()),
                ("status", "success"),
            ],
        );

        info!(
            correlation_id = ?correlation_id,
            dlq_message_id = ?request.dlq_message_id,
            retry_count = %dlq_message.retry_count,
            "✓ Message re-published for retry"
        );

        Ok(RetryMessageData {
            dlq_message_id: request.dlq_message_id,
            new_retry_count: dlq_message.retry_count,
            next_retry_at: Some(next_retry_at),
        })
    }

    /// List DLQ messages for a topic
    pub async fn list_dlq_messages(
        &self,
        request: ListDlqMessagesRequest,
    ) -> Result<ListDlqMessagesData> {
        let start = Instant::now();

        // 1. Correlation ID (check empty then generate)
        let correlation_id = ensure_correlation_id(&request.correlation_id);

        info!(
            correlation_id = ?correlation_id,
            topic = %request.topic,
            "Listing DLQ messages"
        );

        request.validate()?;

        // Fetch DLQ messages from repository with pagination
        let page_token_opt = if request.page_token.is_empty() {
            None
        } else {
            Some(request.page_token.as_str())
        };

        let (messages, next_page_token) = self
            .dlq_repository
            .list_by_topic(&request.topic, request.page_size, page_token_opt)
            .await?;

        let total_count = messages.len() as i32;

        self.metrics
            .record_duration("message_consumption.list_dlq_messages", start.elapsed());
        self.metrics.increment_counter(
            "dlq_list_queries_total",
            &[("topic", &request.topic), ("status", "success")],
        );

        info!(
            correlation_id = ?request.correlation_id,
            topic = %request.topic,
            total_count = %total_count,
            "✓ DLQ messages listed"
        );

        Ok(ListDlqMessagesData {
            messages,
            total_count,
            page_size: request.page_size,
            next_page_token: next_page_token.unwrap_or_default(),
        })
    }

    /// Get a DLQ message by ID
    ///
    /// # Arguments
    /// * `dlq_message_id` - UUID v7 as bytes (16 bytes)
    async fn get_dlq_message(
        &self,
        dlq_message_id: &[u8],
    ) -> Result<Option<DeadLetterQueueMessage>> {
        self.dlq_repository.get(dlq_message_id).await
    }

    /// Update DLQ message retry count
    ///
    /// # Arguments
    /// * `dlq_message_id` - UUID v7 as bytes (16 bytes)
    /// * `retry_count` - New retry count value
    async fn update_dlq_message_retry(
        &self,
        dlq_message_id: &[u8],
        retry_count: i32,
    ) -> Result<()> {
        self.dlq_repository
            .update_retry_count(dlq_message_id, retry_count)
            .await
    }

    /// Helper method to handle message processing errors and route to DLQ
    ///
    /// This is called when message processing fails in handlers. It automatically:
    /// 1. Creates a HandleFailedMessageRequest with error details
    /// 2. Routes the message to the DLQ
    /// 3. Records metrics
    /// 4. Returns gracefully without panicking
    pub async fn handle_processing_error(&self, ctx: ProcessingErrorContext) -> Result<()> {
        let request = HandleFailedMessageRequest {
            correlation_id: ctx.correlation_id.unwrap_or_else(generate_uuid_v7_bytes),
            original_topic: ctx.topic.clone(),
            original_partition: ctx.partition,
            original_offset: ctx.offset,
            message_key: ctx.message_key,
            message_payload: ctx.message_payload,
            error_reason: ctx.error_reason.clone(),
            error_code: Some(ctx.error_code.clone()),
            source_service: ctx.source_service,
        };

        match self.handle_failed_message(request).await {
            Ok(data) => {
                debug!(
                    dlq_message_id = ?data.dlq_message_id,
                    topic = %ctx.topic,
                    "Message routed to DLQ successfully"
                );
                self.metrics.increment_counter(
                    "dlq_auto_routed_total",
                    &[
                        ("topic", &ctx.topic),
                        ("error_code", &ctx.error_code),
                        ("status", "success"),
                    ],
                );
                Ok(())
            }
            Err(e) => {
                error!(
                    topic = %ctx.topic,
                    offset = %ctx.offset,
                    error = %e,
                    "Failed to route message to DLQ"
                );
                self.metrics.increment_counter(
                    "dlq_routing_failures_total",
                    &[("topic", &ctx.topic), ("status", "failed")],
                );
                // Return error but don't panic - log it and continue
                Err(e)
            }
        }
    }
}
