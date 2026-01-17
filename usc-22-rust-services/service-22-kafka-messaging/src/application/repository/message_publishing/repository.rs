//! Message Publishing Repository
//!
//! Data access layer for message publishing operations.
//! Uses Kafka producer for message publishing.

use std::sync::Arc;

use crate::application::models::message_publishing::*;
use crate::infrastructure::{generate_uuid_v7_bytes, Error, ErrorCode, KafkaProducer, Result};

/// Message Publishing Repository
pub struct MessagePublishingRepository {
    kafka_producer: Arc<KafkaProducer>,
}

impl MessagePublishingRepository {
    /// Create new message publishing repository
    pub fn new(kafka_producer: Arc<KafkaProducer>) -> Self {
        Self { kafka_producer }
    }

    /// Publish message
    ///
    /// Publishes a message to Kafka topic and returns partition and offset.
    pub async fn publish_message(&self, request: &PublishMessageRequest) -> Result<(i32, i64)> {
        // Publish message via Kafka producer with metadata
        let headers: Vec<(&str, &[u8])> = request
            .headers
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_bytes()))
            .collect();

        // Use publish_with_headers_and_metadata to get partition and offset
        let metadata = self
            .kafka_producer
            .publish_with_headers_and_metadata(
                &request.topic,
                request.key.as_deref(),
                &request.value,
                headers,
            )
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Kafka producer error: {}", e),
                )
            })?;

        // Extract partition and offset from Delivery struct
        Ok((metadata.partition, metadata.offset))
    }

    /// Publish batch messages
    pub async fn publish_batch(&self, request: &PublishBatchRequest) -> Result<Vec<BatchResult>> {
        let mut results = Vec::new();

        for message in &request.messages {
            let headers: Vec<(&str, &[u8])> = message
                .headers
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_bytes()))
                .collect();

            match self
                .kafka_producer
                .publish_with_headers(
                    &request.topic,
                    message.key.as_deref(),
                    &message.value,
                    headers,
                )
                .await
            {
                Ok(_) => {
                    let message_id = generate_uuid_v7_bytes();
                    results.push(BatchResult {
                        message_id,
                        success: true,
                        offset: 0,    // Default since publish() doesn't return offset
                        partition: 0, // Default since publish() doesn't return partition
                        error_message: None,
                    });
                }
                Err(e) => {
                    let message_id = generate_uuid_v7_bytes();
                    results.push(BatchResult {
                        message_id,
                        success: false,
                        offset: -1,
                        partition: -1,
                        error_message: Some(e.to_string()),
                    });
                }
            }
        }

        Ok(results)
    }
}
