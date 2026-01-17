//! Event Consumer
//!
//! High-level event consumer with offset management, error handling, and consumer group coordination.
//!
//! **Task 2.5**: Implement event consumer functionality
//! - EventConsumer trait with subscribe, commit_offset, and seek operations
//! - Proper offset management and error handling
//! - Consumer group management and rebalancing

use async_trait::async_trait;
use rdkafka::consumer::StreamConsumer;
use rdkafka::Message;
use serde::de::DeserializeOwned;
use std::sync::Arc;
use std::time::Duration;
use tokio_stream::StreamExt;
use usc_platform_shared::errors::{Error, Result};
use usc_platform_shared::kafka::consumer::KafkaConsumer;
use usc_platform_shared::kafka::pool::get_consumer;

use super::event_producer::{Event, EventMetadata};

/// Consumed event with metadata
#[derive(Debug, Clone)]
pub struct ConsumedEvent<T> {
    /// Event metadata
    pub metadata: EventMetadata,
    /// Event payload
    pub payload: T,
    /// Topic where event was consumed from
    pub topic: String,
    /// Partition number
    pub partition: i32,
    /// Offset in partition
    pub offset: i64,
}

/// Event consumer configuration
#[derive(Debug, Clone)]
pub struct EventConsumerConfig {
    /// Kafka broker addresses
    pub brokers: String,
    /// Consumer group ID
    pub group_id: String,
    /// Topics to subscribe to
    pub topics: Vec<String>,
    /// Enable auto-commit (default: true)
    pub auto_commit: bool,
    /// Auto-commit interval (milliseconds)
    pub auto_commit_interval_ms: u64,
    /// Session timeout (milliseconds)
    pub session_timeout_ms: u64,
    /// Max poll interval (milliseconds)
    pub max_poll_interval_ms: u64,
}

impl Default for EventConsumerConfig {
    fn default() -> Self {
        Self {
            brokers: "localhost:9092,localhost:9093,localhost:9094".to_string(),
            group_id: "default-consumer-group".to_string(),
            topics: vec![],
            auto_commit: true,
            auto_commit_interval_ms: 5000,
            session_timeout_ms: 10000,
            max_poll_interval_ms: 300000,
        }
    }
}

/// Event consumer trait for consuming events from Kafka
///
/// **Design Specification**: Implements EventConsumer trait from design.md
/// - subscribe: Subscribe to topics
/// - commit_offset: Manual offset commit
/// - seek_to_beginning: Reset to beginning of topic
#[async_trait]
pub trait EventConsumer: Send + Sync {
    /// Subscribe to topics
    async fn subscribe(&self, topics: &[String]) -> Result<()>;

    /// Consume next event from subscribed topics
    async fn consume_event<T>(&self) -> Result<Option<ConsumedEvent<T>>>
    where
        T: DeserializeOwned + Send + Sync;

    /// Consume event with timeout
    async fn consume_event_with_timeout<T>(
        &self,
        timeout: Duration,
    ) -> Result<Option<ConsumedEvent<T>>>
    where
        T: DeserializeOwned + Send + Sync;

    /// Commit offset for specific topic/partition
    async fn commit_offset(&self, topic: &str, partition: i32, offset: i64) -> Result<()>;

    /// Seek to beginning of topic
    async fn seek_to_beginning(&self, topic: &str) -> Result<()>;

    /// Seek to end of topic
    async fn seek_to_end(&self, topic: &str) -> Result<()>;
}

/// Kafka event consumer implementation
pub struct KafkaEventConsumer {
    #[allow(dead_code)] // Reserved for future configuration options
    config: EventConsumerConfig,
    consumer: Arc<KafkaConsumer>,
}

impl KafkaEventConsumer {
    /// Create new Kafka event consumer
    pub async fn new(config: EventConsumerConfig) -> Result<Self> {
        let consumer = get_consumer(&config.brokers, &config.group_id)
            .await
            .map_err(|e| Error::Internal(format!("Failed to create consumer: {}", e)))?;

        // Subscribe to configured topics
        if !config.topics.is_empty() {
            let topic_refs: Vec<&str> = config.topics.iter().map(|s| s.as_str()).collect();
            consumer
                .subscribe(&topic_refs)
                .map_err(|e| Error::Internal(format!("Failed to subscribe to topics: {}", e)))?;
        }

        Ok(Self { config, consumer })
    }

    /// Deserialize event from message payload
    fn deserialize_event<T>(&self, payload: &[u8]) -> Result<Event<T>>
    where
        T: DeserializeOwned,
    {
        serde_json::from_slice(payload)
            .map_err(|e| Error::Internal(format!("Failed to deserialize event: {}", e)))
    }

    /// Get stream consumer for low-level access
    pub fn as_stream(&self) -> &StreamConsumer {
        self.consumer.as_stream()
    }
}

#[async_trait]
impl EventConsumer for KafkaEventConsumer {
    async fn subscribe(&self, topics: &[String]) -> Result<()> {
        let topic_refs: Vec<&str> = topics.iter().map(|s| s.as_str()).collect();
        self.consumer
            .subscribe(&topic_refs)
            .map_err(|e| Error::Internal(format!("Failed to subscribe to topics: {}", e)))
    }

    async fn consume_event<T>(&self) -> Result<Option<ConsumedEvent<T>>>
    where
        T: DeserializeOwned + Send + Sync,
    {
        let stream_consumer = self.consumer.as_stream();
        let mut message_stream = stream_consumer.stream();

        match message_stream.next().await {
            Some(Ok(message)) => {
                let topic = message.topic().to_string();
                let partition = message.partition();
                let offset = message.offset();

                if let Some(payload) = message.payload() {
                    let event: Event<T> = self.deserialize_event(payload)?;

                    Ok(Some(ConsumedEvent {
                        metadata: event.metadata,
                        payload: event.payload,
                        topic,
                        partition,
                        offset,
                    }))
                } else {
                    Ok(None)
                }
            }
            Some(Err(e)) => Err(Error::Internal(format!("Kafka error: {}", e))),
            None => Ok(None),
        }
    }

    async fn consume_event_with_timeout<T>(
        &self,
        timeout: Duration,
    ) -> Result<Option<ConsumedEvent<T>>>
    where
        T: DeserializeOwned + Send + Sync,
    {
        let stream_consumer = self.consumer.as_stream();
        let mut message_stream = stream_consumer.stream();

        match tokio::time::timeout(timeout, message_stream.next()).await {
            Ok(Some(Ok(message))) => {
                let topic = message.topic().to_string();
                let partition = message.partition();
                let offset = message.offset();

                if let Some(payload) = message.payload() {
                    let event: Event<T> = self.deserialize_event(payload)?;

                    Ok(Some(ConsumedEvent {
                        metadata: event.metadata,
                        payload: event.payload,
                        topic,
                        partition,
                        offset,
                    }))
                } else {
                    Ok(None)
                }
            }
            Ok(Some(Err(e))) => Err(Error::Internal(format!("Kafka error: {}", e))),
            Ok(None) => Ok(None),
            Err(_) => Ok(None), // Timeout
        }
    }

    async fn commit_offset(&self, topic: &str, partition: i32, offset: i64) -> Result<()> {
        self.consumer
            .commit_offsets(topic, partition, offset)
            .map_err(|e| Error::Internal(format!("Failed to commit offset: {}", e)))
    }

    async fn seek_to_beginning(&self, _topic: &str) -> Result<()> {
        // Note: rdkafka doesn't have a direct seek_to_beginning API
        // This would require using assign() and seek() with Offset::Beginning
        // For now, return not implemented
        Err(Error::Internal(
            "seek_to_beginning not yet implemented".to_string(),
        ))
    }

    async fn seek_to_end(&self, _topic: &str) -> Result<()> {
        // Note: rdkafka doesn't have a direct seek_to_end API
        // This would require using assign() and seek() with Offset::End
        // For now, return not implemented
        Err(Error::Internal(
            "seek_to_end not yet implemented".to_string(),
        ))
    }
}

/// Event stream for consuming events continuously
pub struct EventStream<T> {
    consumer: Arc<KafkaEventConsumer>,
    _phantom: std::marker::PhantomData<T>,
}

impl<T> EventStream<T>
where
    T: DeserializeOwned + Send + Sync,
{
    /// Create new event stream
    pub fn new(consumer: Arc<KafkaEventConsumer>) -> Self {
        Self {
            consumer,
            _phantom: std::marker::PhantomData,
        }
    }

    /// Consume next event from stream
    pub async fn next(&self) -> Result<Option<ConsumedEvent<T>>> {
        self.consumer.consume_event().await
    }

    /// Consume next event with timeout
    pub async fn next_with_timeout(&self, timeout: Duration) -> Result<Option<ConsumedEvent<T>>> {
        self.consumer.consume_event_with_timeout(timeout).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
    struct TestPayload {
        message: String,
        count: i32,
    }

    #[test]
    fn test_event_consumer_config_default() {
        let config = EventConsumerConfig::default();

        assert!(config.auto_commit);
        assert_eq!(config.auto_commit_interval_ms, 5000);
        assert_eq!(config.session_timeout_ms, 10000);
        assert_eq!(config.group_id, "default-consumer-group");
    }

    #[test]
    fn test_consumed_event_structure() {
        let metadata = EventMetadata {
            event_id: "test-123".to_string(),
            event_type: "test.event".to_string(),
            source: "test-service".to_string(),
            timestamp: 1234567890,
            correlation_id: Some("corr-456".to_string()),
            version: "1.0".to_string(),
        };

        let payload = TestPayload {
            message: "test".to_string(),
            count: 42,
        };

        let consumed = ConsumedEvent {
            metadata: metadata.clone(),
            payload: payload.clone(),
            topic: "test-topic".to_string(),
            partition: 0,
            offset: 100,
        };

        assert_eq!(consumed.metadata.event_id, "test-123");
        assert_eq!(consumed.payload.message, "test");
        assert_eq!(consumed.topic, "test-topic");
        assert_eq!(consumed.partition, 0);
        assert_eq!(consumed.offset, 100);
    }
}
