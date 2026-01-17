//! gRPC API
//!
//! Core gRPC server implementation with 7 Kafka services.
//!
//! ## Modules
//!
//! - `client`: gRPC client creation and connection management
//! - `interceptors`: Interceptor utilities (auth, rate limiting, metrics)
//! - `server`: Main gRPC server implementation
//!
//! ## Design
//!
//! Follows clean separation of concerns:
//! - `server.rs`: Server lifecycle, service registration, routing
//! - `interceptors.rs`: Helper functions for interceptor logic
//! - `client.rs`: Client connection factory and pooling
//!
//! ## Architecture
//!
//! ### Combined Interceptor Pattern
//!
//! Uses Tonic's `with_interceptor()` with `CombinedInterceptorImpl`:
//! - Single interceptor instance (shared via Arc for efficiency)
//! - Inline implementation for simplicity
//! - No Tower middleware complexity
//! - Performance: O(1) per request
//!
//! ### Services (7)
//!
//! 1. Schema Registry - Schema management and evolution
//! 2. Topic Management - Topic creation, configuration
//! 3. Message Publishing - Produce messages to topics
//! 4. Message Consumption - Consume messages from topics
//! 5. Stream Processing - Stream processing pipelines
//! 6. Monitoring - Health checks and metrics
//! 7. Consumer Group Management - Consumer group operations
//!
//! ### Security
//!
//! - Opaque Token authentication (required for all private methods)
//! - Rate limiting (per-method, configurable)
//! - Public endpoints: health checks, reflection

pub mod client;
pub mod interceptors;
pub mod server;

pub use client::KafkaGrpcClient;
pub use interceptors::{
    create_rate_limit_key, extract_bearer_token, extract_method_path, is_public_method,
};
pub use server::{GrpcServer, ServerConfig};
