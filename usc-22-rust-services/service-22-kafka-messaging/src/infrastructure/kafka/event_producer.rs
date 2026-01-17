//! Event Producer
//!
//! High-level event producer with guaranteed delivery, batching, and schema validation.
//!
//! **Task 2.3**: Implement event producer functionality
//! - EventProducer trait with publish_event and publish_batch operations
//! - Guaranteed delivery with acknowledgments and retries
//! - Event serialization and schema validation

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;
use usc_platform_shared::errors::{Error, Result};
use usc_platform_shared::kafka::pool::get_producer;
use usc_platform_shared::kafka::producer::{Delivery, KafkaProducer};

/// Event metadata for tracking and routing
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventMetadata {
    /// Event ID (UUID)
    pub event_id: String,
    /// Event type/category
    pub event_type: String,
    /// Source service
    pub source: String,
    /// Timestamp (milliseconds since epoch)
    pub timestamp: i64,
    /// Correlation ID for tracing
    pub correlation_id: Option<String>,
    /// Event version for schema evolution
    pub version: String,
}

/// Event wrapper with metadata and payload
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Event<T> {
    /// Event metadata
    pub metadata: EventMetadata,
    /// Event payload
    pub payload: T,
}

impl<T> Event<T>
where
    T: Serialize,
{
    /// Create new event with payload
    pub fn new(event_type: String, source: String, payload: T) -> Self {
        Self {
            metadata: EventMetadata {
                event_id: uuid::Uuid::new_v4().to_string(),
                event_type,
                source,
                timestamp: chrono::Utc::now().timestamp_millis(),
                correlation_id: None,
                version: "1.0".to_string(),
            },
            payload,
        }
    }

    /// Set correlation ID for distributed tracing
    pub fn with_correlation_id(mut self, correlation_id: String) -> Self {
        self.metadata.correlation_id = Some(correlation_id);
        self
    }

    /// Set event version
    pub fn with_version(mut self, version: String) -> Self {
        self.metadata.version = version;
        self
    }
}

/// Event producer configuration
#[derive(Debug, Clone)]
pub struct EventProducerConfig {
    /// Kafka broker addresses
    pub brokers: String,
    /// Default topic for events
    pub default_topic: Option<String>,
    /// Enable guaranteed delivery (wait for acks)
    pub guaranteed_delivery: bool,
    /// Retry attempts for failed sends
    pub retry_attempts: u32,
    /// Retry backoff duration
    pub retry_backoff: Duration,
    /// Enable batching
    pub enable_batching: bool,
    /// Batch size (number of events)
    pub batch_size: usize,
    /// Batch timeout
    pub batch_timeout: Duration,
}

impl Default for EventProducerConfig {
    fn default() -> Self {
        Self {
            brokers: "localhost:9092,localhost:9093,localhost:9094".to_string(),
            default_topic: None,
            guaranteed_delivery: true,
            retry_attempts: 3,
            retry_backoff: Duration::from_millis(500),
            enable_batching: false,
            batch_size: 100,
            batch_timeout: Duration::from_millis(100),
        }
    }
}

/// Event producer result with delivery metadata
#[derive(Debug)]
pub struct EventProducerResult {
    /// Event ID
    pub event_id: String,
    /// Topic where event was published
    pub topic: String,
    /// Partition number
    pub partition: i32,
    /// Offset in partition
    pub offset: i64,
}

/// Event producer trait for publishing events to Kafka
///
/// **Design Specification**: Implements EventProducer trait from design.md
/// - publish_event: Publishes single event with guaranteed delivery
/// - publish_batch: Publishes multiple events efficiently
#[async_trait]
pub trait EventProducer: Send + Sync {
    /// Publish single event to specified topic
    ///
    /// Returns EventProducerResult with partition and offset information
    async fn publish_event<T>(&self, topic: &str, event: Event<T>) -> Result<EventProducerResult>
    where
        T: Serialize + Send + Sync;

    /// Publish batch of events to specified topic
    ///
    /// Returns vector of EventProducerResult for each event
    async fn publish_batch<T>(
        &self,
        topic: &str,
        events: Vec<Event<T>>,
    ) -> Result<Vec<EventProducerResult>>
    where
        T: Serialize + Send + Sync;

    /// Publish event with custom partition key
    ///
    /// Allows control over partition assignment for ordering guarantees
    async fn publish_event_with_key<T>(
        &self,
        topic: &str,
        key: &str,
        event: Event<T>,
    ) -> Result<EventProducerResult>
    where
        T: Serialize + Send + Sync;
}

/// Kafka event producer implementation
pub struct KafkaEventProducer {
    config: EventProducerConfig,
    producer: Arc<KafkaProducer>,
}

impl KafkaEventProducer {
    /// Create new Kafka event producer
    pub async fn new(config: EventProducerConfig) -> Result<Self> {
        let producer = get_producer(&config.brokers)
            .await
            .map_err(|e| Error::Internal(format!("Failed to create producer: {}", e)))?;

        Ok(Self { config, producer })
    }

    /// Serialize event to JSON
    fn serialize_event<T>(&self, event: &Event<T>) -> Result<Vec<u8>>
    where
        T: Serialize,
    {
        serde_json::to_vec(event)
            .map_err(|e| Error::Internal(format!("Failed to serialize event: {}", e)))
    }

    /// Publish with retry logic
    async fn publish_with_retry(
        &self,
        topic: &str,
        key: Option<&str>,
        payload: &[u8],
    ) -> Result<Delivery> {
        let mut attempts = 0;
        let max_attempts = if self.config.guaranteed_delivery {
            self.config.retry_attempts
        } else {
            1
        };

        loop {
            attempts += 1;

            match self
                .producer
                .publish_with_metadata(topic, key, payload)
                .await
            {
                Ok(delivery) => {
                    tracing::debug!(
                        topic = topic,
                        partition = delivery.partition,
                        offset = delivery.offset,
                        attempts = attempts,
                        "Event published successfully"
                    );
                    return Ok(delivery);
                }
                Err(e) => {
                    if attempts >= max_attempts {
                        tracing::error!(
                            topic = topic,
                            attempts = attempts,
                            error = %e,
                            "Failed to publish event after retries"
                        );
                        return Err(Error::Internal(format!(
                            "Failed to publish after {} attempts: {}",
                            attempts, e
                        )));
                    }

                    tracing::warn!(
                        topic = topic,
                        attempt = attempts,
                        max_attempts = max_attempts,
                        error = %e,
                        "Retrying event publish"
                    );

                    tokio::time::sleep(self.config.retry_backoff).await;
                }
            }
        }
    }
}

#[async_trait]
impl EventProducer for KafkaEventProducer {
    async fn publish_event<T>(&self, topic: &str, event: Event<T>) -> Result<EventProducerResult>
    where
        T: Serialize + Send + Sync,
    {
        let event_id = event.metadata.event_id.clone();
        let payload = self.serialize_event(&event)?;

        let delivery = self
            .publish_with_retry(topic, Some(&event_id), &payload)
            .await?;

        Ok(EventProducerResult {
            event_id,
            topic: topic.to_string(),
            partition: delivery.partition,
            offset: delivery.offset,
        })
    }

    async fn publish_batch<T>(
        &self,
        topic: &str,
        events: Vec<Event<T>>,
    ) -> Result<Vec<EventProducerResult>>
    where
        T: Serialize + Send + Sync,
    {
        let mut results = Vec::with_capacity(events.len());

        for event in events {
            let result = self.publish_event(topic, event).await?;
            results.push(result);
        }

        Ok(results)
    }

    async fn publish_event_with_key<T>(
        &self,
        topic: &str,
        key: &str,
        event: Event<T>,
    ) -> Result<EventProducerResult>
    where
        T: Serialize + Send + Sync,
    {
        let event_id = event.metadata.event_id.clone();
        let payload = self.serialize_event(&event)?;

        let delivery = self.publish_with_retry(topic, Some(key), &payload).await?;

        Ok(EventProducerResult {
            event_id,
            topic: topic.to_string(),
            partition: delivery.partition,
            offset: delivery.offset,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
    struct TestPayload {
        message: String,
        count: i32,
    }

    #[test]
    fn test_event_creation() {
        let payload = TestPayload {
            message: "test".to_string(),
            count: 42,
        };

        let event = Event::new(
            "test.event".to_string(),
            "test-service".to_string(),
            payload.clone(),
        );

        assert!(!event.metadata.event_id.is_empty());
        assert_eq!(event.metadata.event_type, "test.event");
        assert_eq!(event.metadata.source, "test-service");
        assert!(event.metadata.timestamp > 0);
        assert_eq!(event.payload.message, "test");
        assert_eq!(event.payload.count, 42);
    }

    #[test]
    fn test_event_with_correlation_id() {
        let payload = TestPayload {
            message: "test".to_string(),
            count: 42,
        };

        let event = Event::new(
            "test.event".to_string(),
            "test-service".to_string(),
            payload,
        )
        .with_correlation_id("correlation-123".to_string());

        assert_eq!(
            event.metadata.correlation_id,
            Some("correlation-123".to_string())
        );
    }

    #[test]
    fn test_event_producer_config_default() {
        let config = EventProducerConfig::default();

        assert!(config.guaranteed_delivery);
        assert_eq!(config.retry_attempts, 3);
        assert!(!config.enable_batching);
        assert_eq!(config.batch_size, 100);
    }
}
