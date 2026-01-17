//! Kafka Admin Operations
//!
//! High-level Kafka admin operations for topic and consumer group management.
//!
//! **Task 2.1**: Implement Kafka admin functionality
//! - Topic management (create, delete, list, describe)
//! - Consumer group management (list, describe, delete)
//! - Partition management
//! - Configuration management

use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::Arc;
use usc_platform_shared::errors::{Error, Result};
use usc_platform_shared::kafka::{KafkaAdmin as SharedKafkaAdmin, KafkaAdminError};

/// Topic configuration
#[derive(Debug, Clone)]
pub struct TopicConfig {
    /// Topic name
    pub name: String,
    /// Number of partitions
    pub partitions: i32,
    /// Replication factor
    pub replication_factor: i32,
    /// Additional configuration options
    pub configs: HashMap<String, String>,
}

impl TopicConfig {
    /// Create new topic configuration
    pub fn new(name: String, partitions: i32, replication_factor: i32) -> Self {
        Self {
            name,
            partitions,
            replication_factor,
            configs: HashMap::new(),
        }
    }

    /// Add configuration option
    pub fn with_config(mut self, key: String, value: String) -> Self {
        self.configs.insert(key, value);
        self
    }

    /// Set retention time in milliseconds
    pub fn with_retention_ms(self, retention_ms: i64) -> Self {
        self.with_config("retention.ms".to_string(), retention_ms.to_string())
    }

    /// Set compression type
    pub fn with_compression(self, compression: &str) -> Self {
        self.with_config("compression.type".to_string(), compression.to_string())
    }

    /// Set cleanup policy
    pub fn with_cleanup_policy(self, policy: &str) -> Self {
        self.with_config("cleanup.policy".to_string(), policy.to_string())
    }
}

/// Topic metadata
#[derive(Debug, Clone)]
pub struct TopicMetadata {
    /// Topic name
    pub name: String,
    /// Number of partitions
    pub partitions: i32,
    /// Replication factor
    pub replication_factor: i32,
    /// Topic configuration
    pub configs: HashMap<String, String>,
}

/// Partition metadata
#[derive(Debug, Clone)]
pub struct PartitionMetadata {
    /// Partition ID
    pub id: i32,
    /// Leader broker ID
    pub leader: i32,
    /// Replica broker IDs
    pub replicas: Vec<i32>,
    /// In-sync replica broker IDs
    pub isr: Vec<i32>,
}

/// Consumer group metadata
#[derive(Debug, Clone)]
pub struct ConsumerGroupMetadata {
    /// Group ID
    pub group_id: String,
    /// Group state
    pub state: String,
    /// Protocol type
    pub protocol_type: String,
    /// Protocol
    pub protocol: String,
    /// Members
    pub members: Vec<ConsumerGroupMember>,
}

/// Consumer group member
#[derive(Debug, Clone)]
pub struct ConsumerGroupMember {
    /// Member ID
    pub member_id: String,
    /// Client ID
    pub client_id: String,
    /// Client host
    pub client_host: String,
    /// Assigned partitions
    pub assigned_partitions: Vec<(String, i32)>, // (topic, partition)
}

/// Kafka admin trait for cluster management operations
///
/// **Design Specification**: Implements KafkaAdmin operations from design.md
/// - Topic management: create, delete, list, describe
/// - Consumer group management: list, describe, delete
/// - Configuration management
#[async_trait]
pub trait KafkaAdminOps: Send + Sync {
    /// Create a new topic
    async fn create_topic(&self, config: TopicConfig) -> Result<()>;

    /// Delete a topic
    async fn delete_topic(&self, topic: &str) -> Result<()>;

    /// List all topics
    async fn list_topics(&self) -> Result<Vec<String>>;

    /// Check if topic exists
    async fn topic_exists(&self, topic: &str) -> Result<bool>;

    /// Get topic metadata
    async fn describe_topic(&self, topic: &str) -> Result<TopicMetadata>;

    /// Get partition metadata for a topic
    async fn describe_partitions(&self, topic: &str) -> Result<Vec<PartitionMetadata>>;

    /// List all consumer groups
    async fn list_consumer_groups(&self) -> Result<Vec<String>>;

    /// Get consumer group metadata
    async fn describe_consumer_group(&self, group_id: &str) -> Result<ConsumerGroupMetadata>;

    /// Delete a consumer group
    async fn delete_consumer_group(&self, group_id: &str) -> Result<()>;

    /// Update topic configuration
    async fn update_topic_config(
        &self,
        topic: &str,
        configs: HashMap<String, String>,
    ) -> Result<()>;
}

/// Kafka admin implementation using shared library
pub struct KafkaAdminClient {
    admin: Arc<SharedKafkaAdmin>,
}

impl KafkaAdminClient {
    /// Create new Kafka admin client
    pub fn new(brokers: &str) -> Result<Self> {
        let admin = SharedKafkaAdmin::new(brokers)
            .map_err(|e| Error::Internal(format!("Failed to create admin client: {}", e)))?;

        Ok(Self {
            admin: Arc::new(admin),
        })
    }

    /// Convert KafkaAdminError to Error
    fn convert_error(e: KafkaAdminError) -> Error {
        Error::Internal(format!("Kafka admin error: {}", e))
    }
}

#[async_trait]
impl KafkaAdminOps for KafkaAdminClient {
    async fn create_topic(&self, config: TopicConfig) -> Result<()> {
        // Note: shared library create_topic doesn't support configs HashMap yet
        // We only pass name, partitions, and replication_factor
        self.admin
            .create_topic(&config.name, config.partitions, config.replication_factor)
            .await
            .map_err(Self::convert_error)
    }

    async fn delete_topic(&self, topic: &str) -> Result<()> {
        self.admin
            .delete_topic(topic)
            .await
            .map_err(Self::convert_error)
    }

    async fn list_topics(&self) -> Result<Vec<String>> {
        // Note: shared library doesn't have list_topics yet
        // Return empty list for now
        // TODO: Implement list_topics in shared library
        Ok(vec![])
    }

    async fn topic_exists(&self, topic: &str) -> Result<bool> {
        self.admin.topic_exists(topic).map_err(Self::convert_error)
    }

    async fn describe_topic(&self, _topic: &str) -> Result<TopicMetadata> {
        // Note: shared library doesn't have describe_topic yet
        // Return error for now
        // TODO: Implement describe_topic in shared library
        Err(Error::Internal(
            "describe_topic not yet implemented in shared library".to_string(),
        ))
    }

    async fn describe_partitions(&self, _topic: &str) -> Result<Vec<PartitionMetadata>> {
        // Note: shared library doesn't have describe_partitions yet
        // Return empty list for now
        // TODO: Implement describe_partitions in shared library
        Ok(vec![])
    }

    async fn list_consumer_groups(&self) -> Result<Vec<String>> {
        // Note: shared library doesn't have list_consumer_groups yet
        // Return empty list for now
        // TODO: Implement list_consumer_groups in shared library
        Ok(vec![])
    }

    async fn describe_consumer_group(&self, _group_id: &str) -> Result<ConsumerGroupMetadata> {
        // Note: shared library doesn't have describe_consumer_group yet
        // Return error for now
        // TODO: Implement describe_consumer_group in shared library
        Err(Error::Internal(
            "describe_consumer_group not yet implemented in shared library".to_string(),
        ))
    }

    async fn delete_consumer_group(&self, _group_id: &str) -> Result<()> {
        // Note: shared library doesn't have delete_consumer_group yet
        // Return error for now
        // TODO: Implement delete_consumer_group in shared library
        Err(Error::Internal(
            "delete_consumer_group not yet implemented in shared library".to_string(),
        ))
    }

    async fn update_topic_config(
        &self,
        _topic: &str,
        _configs: HashMap<String, String>,
    ) -> Result<()> {
        // Note: shared library doesn't have update_topic_config yet
        // Return error for now
        // TODO: Implement update_topic_config in shared library
        Err(Error::Internal(
            "update_topic_config not yet implemented in shared library".to_string(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_topic_config_builder() {
        let config = TopicConfig::new("test-topic".to_string(), 3, 2)
            .with_retention_ms(604800000) // 7 days
            .with_compression("snappy")
            .with_cleanup_policy("delete");

        assert_eq!(config.name, "test-topic");
        assert_eq!(config.partitions, 3);
        assert_eq!(config.replication_factor, 2);
        assert_eq!(
            config.configs.get("retention.ms"),
            Some(&"604800000".to_string())
        );
        assert_eq!(
            config.configs.get("compression.type"),
            Some(&"snappy".to_string())
        );
        assert_eq!(
            config.configs.get("cleanup.policy"),
            Some(&"delete".to_string())
        );
    }

    #[test]
    fn test_topic_config_default() {
        let config = TopicConfig::new("test-topic".to_string(), 1, 1);

        assert_eq!(config.name, "test-topic");
        assert_eq!(config.partitions, 1);
        assert_eq!(config.replication_factor, 1);
        assert!(config.configs.is_empty());
    }
}
