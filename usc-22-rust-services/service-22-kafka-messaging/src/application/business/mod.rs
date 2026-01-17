//! Business Logic Services
//!
//! Domain-specific business logic implementations for Kafka Messaging Service.
//!
//! ## Responsibilities
//!
//! - **Event Streaming Service**: Centralized event streaming cho all services
//! - **Message Queue Service**: Reliable message delivery + processing
//! - **Real-time Pipeline Service**: Stream processing cho analytics + monitoring
//! - **Service Communication Service**: Asynchronous inter-service communication
//! - **Event Sourcing Service**: Event store cho audit trails + state reconstruction
//! - **Message Consumption Service**: Event consumption with Dead Letter Queue handling + retry logic
//! - **Topic Management Service**: Dynamic topic creation + partitioning
//! - **Performance Monitoring Service**: Comprehensive metrics + health monitoring
//! - **Streaming Service**: Real-time event streaming
//!
//! ## Services use models from `application::models` for domain entities.
//!
//! ## Architecture Note
//!
//! Service-22 uses **KRaft (Kafka Raft)** mode - modern consensus protocol, không cần ZooKeeper.
//! Uses rdkafka crate for Kafka operations and custom stream processing (thay vì Kafka Streams/Apache Flink).
//!
//! ## TODO: Implementation Tasks
//!
//! ### 1. Event Streaming Service
//! - [ ] Create `event_streaming/service.rs`:
//!   - Implement `publish_event` method:
//!     - Publish event to Kafka topic using rdkafka
//!     - Use Schema Registry (schema-registry-client) for schema validation
//!     - Return event_id
//!   - Implement `subscribe_to_events` method:
//!     - Subscribe to Kafka topic
//!     - Process events
//!     - Return event stream
//!
//! ### 2. Message Queue Service
//! - [ ] Create `message_queue/service.rs`:
//!   - Implement `enqueue_message` method:
//!     - Enqueue message to Kafka topic
//!     - Ensure reliable delivery
//!     - Return message_id
//!   - Implement `dequeue_message` method:
//!     - Dequeue message from Kafka topic
//!     - Process message
//!     - Return message
//!
//! ### 3. Real-time Pipeline Service
//! - [ ] Create `real_time_pipeline/service.rs`:
//!   - Implement `process_stream` method:
//!     - Process event stream using custom stream processing
//!     - Aggregate data for analytics
//!     - Publish to output topics
//!
//! ### 4. Service Communication Service
//! - [ ] Create `service_communication/service.rs`:
//!   - Implement `send_message` method:
//!     - Send asynchronous message to service
//!     - Use Kafka for message delivery
//!     - Return message_id
//!
//! ### 5. Event Sourcing Service
//! - [ ] Create `event_sourcing/service.rs`:
//!   - Implement `store_event` method:
//!     - Store event in event store (Kafka + ScyllaDB)
//!     - Return event_id
//!   - Implement `reconstruct_state` method:
//!     - Reconstruct state from events
//!     - Return reconstructed state
//!
//! ### 6. Topic Management Service
//! - [ ] Create `topic_management/service.rs`:
//!   - Implement `create_topic` method:
//!     - Create Kafka topic dynamically
//!     - Configure partitioning
//!     - Return topic_name
//!   - Implement `get_topic_info` method:
//!     - Get topic information
//!     - Return TopicInfo domain model
//!
//! ### 8. Performance Monitoring Service
//! - [ ] Create `performance_monitoring/service.rs`:
//!   - Implement `get_kafka_metrics` method:
//!     - Get Kafka performance metrics
//!     - Return KafkaMetrics domain model
//!   - Implement `monitor_health` method:
//!     - Monitor Kafka cluster health
//!     - Return HealthStatus domain model
//!
//! ### 9. Streaming Service
//! - [ ] Create `streaming/service.rs`:
//!   - Implement `stream_events` method:
//!     - Setup gRPC streaming
//!     - Subscribe to Kafka topics
//!     - Stream events to client
//!
//! - [ ] **Error Handling**:
//!   - Retry strategy: Exponential backoff cho transient errors (Kafka broker unavailable, Schema Registry timeout, ScyllaDB connection failures)
//!   - Max retries: 3, timeout per request: 10s (for Kafka operations), 5s (for Schema Registry), 5s (for ScyllaDB operations)
//!   - Circuit breaker: Open sau 5 failures, half-open sau 30s
//!   - Error mapping: Map Kafka errors, Schema Registry errors, DLQ errors → domain errors
//!   - Error codes: KAFKA_ERROR for Kafka broker failures, SCHEMA_REGISTRY_ERROR for Schema Registry failures, DLQ_ERROR for dead letter queue failures, TOPIC_ERROR for topic management failures
//! - [ ] **Caching Strategy**:
//!   - Cache key format: `topic_info:{topic_name}`, `schema:{schema_id}`, `consumer_group:{group_id}`, `stream_processor:{processor_id}`, `kafka_metrics:{time_period}`
//!   - Cache TTL: 5 minutes for topic info, 10 minutes for schemas, 2 minutes for consumer groups, 1 minute for stream processors, 1 minute for Kafka metrics
//!   - Cache invalidation: On topic create/update, invalidate `topic_info:{topic_name}`; on schema update, invalidate `schema:{schema_id}`; on consumer group update, invalidate `consumer_group:{group_id}`
//!   - Use EnhancedMultiTierCache từ shared library
//! - [ ] **Integration với services khác**:
//!   - Service-08 Monitoring: Get Kafka cluster health, performance metrics for monitoring (gRPC calls)
//!   - Service-22 Kafka: Self-integration - all services publish events to Kafka topics managed by Service-22 (Kafka events)
//! - [ ] **Data stores**:
//!   - Kafka: Event streaming (all topics), message queues, event store, dead letter queues
//!   - ScyllaDB: Event sourcing (`event_store` table), dead letter queue records (`dlq_messages` table), topic metadata (`topic_metadata` table), consumer group metadata (`consumer_groups` table), stream processor metadata (`stream_processors` table)
//!   - Schema Registry: Schema storage and validation (Avro, JSON Schema, Protobuf schemas)
//!   - Redis: Topic info cache (`topic_info:{topic_name}`), schema cache (`schema:{schema_id}`), consumer group cache (`consumer_group:{group_id}`), stream processor cache (`stream_processor:{processor_id}`)
//! - [ ] **Observability**:
//!   - Metrics: `events_published_total`, `events_consumed_total`, `messages_enqueued_total`, `messages_dequeued_total`, `dlq_messages_total`, `topics_created_total`, `stream_processing_duration`, `kafka_lag_seconds`, `kafka_throughput_bytes_per_sec`
//!   - Kafka events: Service-22 manages all Kafka topics, events are published by other services
//!   - Structured logging: Log all Kafka operations với correlation_id, event_id, topic_name, partition, offset, operation_type, processing_duration

// Business services matching proto file names
pub mod consumer_group_management;
pub mod event_sourcing;
pub mod message_consumption;
pub mod message_publishing;
pub mod monitoring;
pub mod schema_registry;
pub mod service_communication;
pub mod stream_processing;
pub mod topic_management;

// Re-export commonly used types
pub use consumer_group_management::ConsumerGroupManagementService;
pub use event_sourcing::EventSourcingService;
pub use message_consumption::MessageConsumptionService;
pub use message_publishing::MessagePublishingService;
pub use monitoring::MonitoringService;
pub use schema_registry::SchemaRegistryService;
pub use service_communication::ServiceCommunicationService;
pub use stream_processing::StreamProcessingService;
pub use topic_management::TopicManagementService;
