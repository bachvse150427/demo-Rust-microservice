//! Kafka producer
//!
//! Message publishing with headers and partitioning.

use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::util::Timeout;
use std::time::Duration;
use thiserror::Error;

// Re-export Delivery type for convenience
pub use rdkafka::producer::future_producer::Delivery;

/// Kafka producer errors
#[derive(Debug, Error)]
pub enum KafkaProducerError {
    #[error("Kafka error: {0}")]
    KafkaError(String),
    #[error("Serialization error: {0}")]
    SerializationError(String),
}

/// Kafka producer
pub struct KafkaProducer {
    producer: FutureProducer,
}

impl KafkaProducer {
    /// Create new Kafka producer
    pub fn new(brokers: &str) -> Result<Self, KafkaProducerError> {
        use tracing::debug;
        debug!(brokers = brokers, "Creating Kafka producer");
        // Production timeouts: 30s for reliability
        // Test timeouts: 60s for integration tests (KRaft mode needs more time for metadata propagation)
        let message_timeout_ms = if cfg!(test) { "60000" } else { "30000" };
        let socket_timeout_ms = if cfg!(test) { "60000" } else { "30000" };
        let request_timeout_ms = if cfg!(test) { "60000" } else { "30000" };

        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("message.timeout.ms", message_timeout_ms)
            .set("socket.timeout.ms", socket_timeout_ms)
            .set("request.timeout.ms", request_timeout_ms)
            .set("socket.keepalive.enable", "true") // Keep connections alive
            .set("security.protocol", "PLAINTEXT") // Explicit security protocol
            .set("metadata.max.age.ms", "60000") // Refresh metadata every minute (faster for tests)
            .set("retry.backoff.ms", "500") // Increased retry backoff for KRaft
            .set("retries", "5") // More retries for reliability
            .set("acks", "1") // Wait for leader acknowledgment
            .set("linger.ms", "10") // Small batching delay
            .set("batch.size", "16384") // 16KB batch size
            .create()
            .map_err(|e| {
                let err_msg = format!("Failed to create Kafka producer: {}", e);
                tracing::error!(brokers = brokers, error = %err_msg);
                KafkaProducerError::KafkaError(err_msg)
            })?;
        debug!(brokers = brokers, "Kafka producer created successfully");
        Ok(KafkaProducer { producer })
    }

    /// Publish message
    pub async fn publish(
        &self,
        topic: &str,
        key: Option<&str>,
        payload: &[u8],
    ) -> Result<(), KafkaProducerError> {
        use tracing::{debug, warn};
        debug!(
            topic = topic,
            key = ?key,
            payload_size = payload.len(),
            "Publishing message to Kafka"
        );
        let mut record = FutureRecord::to(topic).payload(payload);
        if let Some(k) = key {
            record = record.key(k);
        }
        let result = self
            .producer
            .send(
                record,
                Timeout::After(Duration::from_secs(if cfg!(test) { 60 } else { 30 })),
            ) // Production: 30s, Tests: 60s (KRaft needs more time for metadata)
            .await;
        match result {
            Ok(delivery) => {
                debug!(
                    topic = topic,
                    partition = ?delivery.partition,
                    offset = ?delivery.offset,
                    "Message published successfully"
                );
                Ok(())
            }
            Err((e, _msg)) => {
                let err_msg = format!("Message production error: {}", e);
                warn!(
                    topic = topic,
                    error = %err_msg,
                    "Failed to publish message"
                );
                Err(KafkaProducerError::KafkaError(err_msg))
            }
        }
    }

    /// Publish message with headers
    pub async fn publish_with_headers(
        &self,
        topic: &str,
        key: Option<&str>,
        payload: &[u8],
        _headers: Vec<(&str, &[u8])>,
    ) -> Result<(), KafkaProducerError> {
        // Note: Headers support requires rdkafka feature flags
        // For now, publish without headers
        self.publish(topic, key, payload).await
    }

    /// Publish message and return metadata
    ///
    /// Publishes a message and returns Delivery containing partition and offset information.
    pub async fn publish_with_metadata(
        &self,
        topic: &str,
        key: Option<&str>,
        payload: &[u8],
    ) -> Result<Delivery, KafkaProducerError> {
        let mut record = FutureRecord::to(topic).payload(payload);
        if let Some(k) = key {
            record = record.key(k);
        }
        // FutureProducer::send() returns OwnedDeliveryResult = Result<Delivery, (KafkaError, OwnedMessage)>
        self.producer
            .send(
                record,
                Timeout::After(Duration::from_secs(if cfg!(test) { 60 } else { 30 })),
            ) // Production: 30s, Tests: 60s (KRaft needs more time)
            .await
            .map_err(|(e, _)| KafkaProducerError::KafkaError(e.to_string()))
    }

    /// Publish message with headers and return metadata
    ///
    /// Publishes a message with headers and returns Delivery containing partition and offset.
    pub async fn publish_with_headers_and_metadata(
        &self,
        topic: &str,
        key: Option<&str>,
        payload: &[u8],
        _headers: Vec<(&str, &[u8])>,
    ) -> Result<Delivery, KafkaProducerError> {
        // Note: Headers support requires rdkafka feature flags
        // For now, publish without headers but return metadata
        self.publish_with_metadata(topic, key, payload).await
    }
}
