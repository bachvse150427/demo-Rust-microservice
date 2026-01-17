//! Request Handlers
//!
//! Bridge between API layer and business layer.
//!
//! ## TODO: Implementation Tasks
//!
//! ### 1. Event Streaming Handler
//! - [ ] Create `event_streaming/handler.rs`:
//!   - Implement EventStreamingService trait
//!   - Register PublishEvent, SubscribeToEvents RPCs
//!   - Use EventStreamingHandler from application layer
//!
//! ### 2. Message Queue Handler
//! - [ ] Create `message_queue/handler.rs`:
//!   - Implement MessageQueueService trait
//!   - Register EnqueueMessage, DequeueMessage RPCs
//!   - Use MessageQueueHandler from application layer
//!
//! ### 3. Real-time Pipeline Handler
//! - [ ] Create `real_time_pipeline/handler.rs`:
//!   - Implement RealTimePipelineService trait
//!   - Register ProcessStream RPC
//!   - Use RealTimePipelineHandler from application layer
//!
//! ### 4. Service Communication Handler
//! - [ ] Create `service_communication/handler.rs`:
//!   - Implement ServiceCommunicationService trait
//!   - Register SendMessage RPC
//!   - Use ServiceCommunicationHandler from application layer
//!
//! ### 5. Event Sourcing Handler
//! - [ ] Create `event_sourcing/handler.rs`:
//!   - Implement EventSourcingService trait
//!   - Register StoreEvent, ReconstructState RPCs
//!   - Use EventSourcingHandler from application layer
//!
//! ### 6. Dead Letter Queue Handler
//! - [ ] Create `dead_letter_queue/handler.rs`:
//!   - Implement DeadLetterQueueService trait
//!   - Register HandleFailedMessage, RetryMessage RPCs
//!   - Use DeadLetterQueueHandler from application layer
//!
//! ### 7. Topic Management Handler
//! - [ ] Create `topic_management/handler.rs`:
//!   - Implement TopicManagementService trait
//!   - Register CreateTopic, GetTopicInfo RPCs
//!   - Use TopicManagementHandler from application layer
//!
//! ### 8. Performance Monitoring Handler
//! - [ ] Create `performance_monitoring/handler.rs`:
//!   - Implement PerformanceMonitoringService trait
//!   - Register GetKafkaMetrics, MonitorHealth RPCs
//!   - Use PerformanceMonitoringHandler from application layer
//!
//! ### 9. Streaming Handler
//! - [ ] Create `streaming/handler.rs`:
//!   - Implement StreamingService trait
//!   - Register StreamEvents RPC (gRPC streaming)
//!   - Use StreamingHandler from application layer

use crate::infrastructure::Error;
use tonic::Status;

/// Convert infrastructure Error to gRPC Status with proper code mapping
///
/// Maps Error variants to appropriate gRPC status codes for production-ready error handling.
pub fn error_to_status(context: &str, e: Error) -> Status {
    match &e {
        Error::NotFound(_) => Status::not_found(format!("{}: {}", context, e)),
        Error::InvalidInput(_) | Error::Validation(_) => {
            Status::invalid_argument(format!("{}: {}", context, e))
        }
        Error::Auth(_) => Status::unauthenticated(format!("{}: {}", context, e)),
        Error::Timeout(_) => Status::deadline_exceeded(format!("{}: {}", context, e)),
        Error::RateLimitExceeded(_) => Status::resource_exhausted(format!("{}: {}", context, e)),
        Error::Database(_) => Status::unavailable(format!("{}: {}", context, e)),
        Error::Config(_) | Error::Internal(_) => Status::internal(format!("{}: {}", context, e)),
    }
}

// Handlers matching proto file names (pure delegation layer)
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
pub use consumer_group_management::ConsumerGroupManagementHandler;
pub use event_sourcing::EventSourcingHandler;
pub use message_consumption::MessageConsumptionHandler;
pub use message_publishing::MessagePublishingHandler;
pub use monitoring::MonitoringHandler;
pub use schema_registry::SchemaRegistryHandler;
pub use service_communication::ServiceCommunicationHandler;
pub use stream_processing::StreamProcessingHandler;
pub use topic_management::TopicManagementHandler;
