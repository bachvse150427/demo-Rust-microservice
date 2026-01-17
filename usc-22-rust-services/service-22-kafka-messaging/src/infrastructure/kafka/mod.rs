//! Kafka Integration
//!
//! Kafka infrastructure management: KRaft mode, Schema Registry, topic management, stream processing.
//!
//! ## TODO: Implementation Tasks
//!
//! ### 1. Kafka Cluster Management (KRaft Mode)
//! - [ ] Use `usc_platform_shared::kafka::admin::KafkaAdminClient` for cluster management
//! - [ ] Configure KRaft mode (Kafka Raft consensus, không cần ZooKeeper)
//! - [ ] Manage Kafka brokers, topics, partitions
//! - [ ] Monitor KRaft quorum status
//!
//! ### 2. Schema Registry Integration
//! - [ ] Use `usc_platform_shared::kafka::schema_registry::SchemaRegistryClient` for schema management
//! - [ ] Register schemas for all event types
//! - [ ] Schema versioning and evolution
//! - [ ] Schema validation for producers and consumers
//!
//! ### 3. Topic Management
//! - [ ] Dynamic topic creation
//! - [ ] Topic partitioning and replication
//! - [ ] Topic configuration management
//!
//! ### 4. Stream Processing
//! - [ ] Use `usc_platform_shared::kafka::pool::get_producer` and `get_consumer` for stream processing
//! - [ ] Custom stream processing (thay vì Kafka Streams/Apache Flink - Java/Scala tools)
//! - [ ] Real-time event processing
//!
//! ### 5. Dead Letter Queue (DLQ)
//! - [ ] Failed message handling
//! - [ ] Retry logic with exponential backoff
//! - [ ] DLQ topic management
//!
//! **Note**: Kafka Messaging service uses shared library Kafka components with KRaft mode support.

// Admin operations module (Task 2.1)
pub mod admin;

// Event producer module (Task 2.3)
pub mod event_producer;

// Event consumer module (Task 2.5)
pub mod event_consumer;

// Schema registry module (Task 2.6)
pub mod schema_registry;

// Re-export specific kafka symbols from shared library
pub use usc_platform_shared::kafka::consumer::KafkaConsumer;
pub use usc_platform_shared::kafka::pool::{get_consumer, get_producer};
pub use usc_platform_shared::kafka::producer::KafkaProducer;
// KafkaAdmin is exported from shared library
pub use usc_platform_shared::kafka::{KafkaAdmin, KafkaAdminError};
// Re-export CLI helpers
pub use usc_platform_shared::kafka::cli::{KafkaCli, KafkaCliConfig};
// Note: SchemaRegistry trait is defined in this module, not re-exported from shared

// Re-export admin types
pub use admin::{
    ConsumerGroupMember, ConsumerGroupMetadata, KafkaAdminClient, KafkaAdminOps, PartitionMetadata,
    TopicConfig, TopicMetadata,
};

// Re-export event producer types
pub use event_producer::{
    Event, EventMetadata, EventProducer, EventProducerConfig, EventProducerResult,
    KafkaEventProducer,
};

// Re-export event consumer types
pub use event_consumer::{
    ConsumedEvent, EventConsumer, EventConsumerConfig, EventStream, KafkaEventConsumer,
};

// Re-export schema registry types
pub use schema_registry::{
    CompatibilityMode, CompatibilityResult, KafkaSchemaRegistry, Schema, SchemaRegistry,
    SchemaRegistryConfig, SchemaType,
};
