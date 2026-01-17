//! Message Publishing Service
//!
//! Business logic for message publishing operations.
//!
//! # UUID v7 Optimization
//! - All UUID fields use binary format (Vec<u8>, 16 bytes)
//! - Headers require string format - convert using uuid_bytes_to_string()

// External crates
use std::sync::Arc;
use std::time::Instant;

// Crate modules
use crate::application::{models::message_publishing::*, repository::MessagePublishingRepository};
use crate::infrastructure::{
    dt_to_ts, ensure_correlation_id, generate_uuid_v7_bytes, uuid_bytes_to_string, MetricsRegistry,
    Result,
};

/// Message Publishing Service
pub struct MessagePublishingService {
    repository: Arc<MessagePublishingRepository>,
    metrics: Arc<MetricsRegistry>,
}

impl MessagePublishingService {
    /// Create new message publishing service
    pub fn new(
        repository: Arc<MessagePublishingRepository>,
        metrics: Arc<MetricsRegistry>,
    ) -> Self {
        Self {
            repository,
            metrics,
        }
    }

    /// Publish message
    pub async fn publish_message(
        &self,
        request: PublishMessageRequest,
    ) -> Result<PublishMessageData> {
        let start = Instant::now();

        let correlation_id = ensure_correlation_id(&request.correlation_id);

        // Logging
        tracing::info!(
            correlation_id = ?correlation_id,
            topic = %request.topic,
            "Publishing message"
        );

        // Business validation
        request.validate()?;

        // Publish message via repository
        let (partition, offset) = self.repository.publish_message(&request).await?;

        // Generate UUID v7 for message_id (16 bytes)
        let message_id = generate_uuid_v7_bytes();

        // Metrics - with detailed labels
        self.metrics
            .record_duration("message_publishing.publish_message", start.elapsed());
        self.metrics.increment_counter(
            "messages_published",
            &[
                ("topic", &request.topic),
                ("status", "success"),
                ("partition", &partition.to_string()),
            ],
        );

        // Logging
        tracing::info!(
            correlation_id = ?correlation_id,
            message_id = ?message_id,
            partition = partition,
            offset = offset,
            "✓ Message published"
        );

        Ok(PublishMessageData {
            message_id,
            offset,
            partition,
            published_at: Some(dt_to_ts(chrono::Utc::now())),
        })
    }

    /// Publish batch
    pub async fn publish_batch(&self, request: PublishBatchRequest) -> Result<PublishBatchData> {
        let start = Instant::now();

        let correlation_id = ensure_correlation_id(&request.correlation_id);

        // Logging
        tracing::info!(
            correlation_id = ?correlation_id,
            topic = %request.topic,
            batch_size = request.messages.len(),
            "Publishing batch messages"
        );

        // Business validation
        request.validate()?;

        // Publish batch messages via repository
        let results = self.repository.publish_batch(&request).await?;
        let published_count = results.iter().filter(|r| r.success).count() as i32;
        let failed_count = results.iter().filter(|r| !r.success).count() as i32;

        // Metrics - with detailed labels
        self.metrics
            .record_duration("message_publishing.publish_batch", start.elapsed());
        self.metrics.increment_counter(
            "batch_messages_published",
            &[
                ("topic", &request.topic),
                (
                    "status",
                    if failed_count > 0 {
                        "partial"
                    } else {
                        "success"
                    },
                ),
                ("batch_size", &request.messages.len().to_string()),
            ],
        );

        // Logging
        tracing::info!(
            correlation_id = ?correlation_id,
            published = published_count,
            failed = failed_count,
            "✓ Batch messages published"
        );

        // Generate UUID v7 for batch_id (16 bytes)
        let batch_id = generate_uuid_v7_bytes();

        Ok(PublishBatchData {
            batch_id,
            published_count,
            failed_count,
            results,
            published_at: Some(dt_to_ts(chrono::Utc::now())),
            status: if failed_count > 0 { 2 } else { 1 }, // 1 = success, 2 = partial
        })
    }

    /// Publish JSON message
    pub async fn publish_json_message(
        &self,
        request: PublishJsonMessageRequest,
    ) -> Result<PublishMessageData> {
        // Convert JSON to bytes
        let value = request.json_data.as_bytes().to_vec();

        // Create PublishMessageRequest from JSON request
        let publish_request = PublishMessageRequest {
            correlation_id: request.correlation_id,
            topic: request.topic,
            key: request.key,
            value,
            headers: request.headers,
            partition: request.partition,
            timestamp: request.timestamp,
            source_service: request.source_service,
            user_id: request.user_id,
        };

        self.publish_message(publish_request).await
    }

    /// Publish with headers
    pub async fn publish_with_headers(
        &self,
        request: PublishWithHeadersRequest,
    ) -> Result<PublishMessageData> {
        // Add event metadata to headers
        let mut headers = request.headers;
        if let Some(event_type) = &request.event_type {
            headers.insert("event_type".to_string(), event_type.clone());
        }
        if let Some(event_version) = &request.event_version {
            headers.insert("event_version".to_string(), event_version.clone());
        }
        // Convert schema_id bytes to string for header
        if let Some(schema_id) = &request.schema_id {
            let schema_str = uuid_bytes_to_string(schema_id);
            if !schema_str.is_empty() {
                headers.insert("schema_id".to_string(), schema_str);
            }
        }

        // Create PublishMessageRequest
        let publish_request = PublishMessageRequest {
            correlation_id: request.correlation_id,
            topic: request.topic,
            key: request.key,
            value: request.value,
            headers,
            partition: request.partition,
            timestamp: request.timestamp,
            source_service: request.source_service,
            user_id: request.user_id,
        };

        self.publish_message(publish_request).await
    }
}
