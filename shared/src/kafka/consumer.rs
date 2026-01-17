//! Kafka consumer
//!
//! Message consumption with consumer groups and offset management.

use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use thiserror::Error;

/// Kafka consumer errors
#[derive(Debug, Error)]
pub enum KafkaConsumerError {
    #[error("Kafka error: {0}")]
    KafkaError(String),
    #[error("Subscription error: {0}")]
    SubscriptionError(String),
}

/// Kafka consumer
pub struct KafkaConsumer {
    consumer: StreamConsumer,
}

impl KafkaConsumer {
    /// Create new Kafka consumer
    pub fn new(brokers: &str, group_id: &str) -> Result<Self, KafkaConsumerError> {
        Self::new_with_auto_commit(brokers, group_id, true)
    }

    /// Create new Kafka consumer with auto-commit configuration
    ///
    /// # Arguments
    /// * `brokers` - Kafka broker addresses (comma-separated)
    /// * `group_id` - Consumer group ID
    /// * `auto_commit` - Enable/disable auto-commit (default: true)
    ///
    /// # Notes
    /// - Auto-commit should be disabled when manually committing offsets
    /// - Disabling auto-commit is recommended for tests that verify manual commit behavior
    pub fn new_with_auto_commit(
        brokers: &str,
        group_id: &str,
        auto_commit: bool,
    ) -> Result<Self, KafkaConsumerError> {
        let consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("group.id", group_id)
            .set("enable.partition.eof", "false")
            .set("session.timeout.ms", "6000")
            .set(
                "enable.auto.commit",
                if auto_commit { "true" } else { "false" },
            )
            .create()
            .map_err(|e| KafkaConsumerError::KafkaError(e.to_string()))?;
        Ok(KafkaConsumer { consumer })
    }

    /// Subscribe to topics
    pub fn subscribe(&self, topics: &[&str]) -> Result<(), KafkaConsumerError> {
        self.consumer
            .subscribe(topics)
            .map_err(|e| KafkaConsumerError::SubscriptionError(e.to_string()))?;
        Ok(())
    }

    /// Get consumer reference for streaming
    pub fn as_stream(&self) -> &StreamConsumer {
        &self.consumer
    }

    /// Commit offsets for topic/partition pairs
    ///
    /// Commits offsets to Kafka broker for the specified topic and partition.
    /// Uses TopicPartitionList to specify offsets to commit.
    pub fn commit_offsets(
        &self,
        topic: &str,
        partition: i32,
        offset: i64,
    ) -> Result<(), KafkaConsumerError> {
        use rdkafka::consumer::Consumer;
        use rdkafka::topic_partition_list::TopicPartitionList;
        use rdkafka::Offset;

        // Create TopicPartitionList with the specified offset
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(topic, partition, Offset::Offset(offset))
            .map_err(|e| {
                KafkaConsumerError::KafkaError(format!("Failed to add partition offset: {}", e))
            })?;

        // Commit offsets synchronously
        self.consumer
            .commit(&tpl, rdkafka::consumer::CommitMode::Sync)
            .map_err(|e| {
                KafkaConsumerError::KafkaError(format!("Failed to commit offsets: {}", e))
            })?;

        Ok(())
    }
}
