//! External Service Clients
//!
//! gRPC clients to other services (optional for Kafka Messaging service).
//!
//! ## TODO: Implementation Tasks
//!
//! ### 1. Service Client Manager
//! - [ ] Use `usc_platform_shared::clients::GrpcClientManager` directly
//! - [ ] No custom implementation needed - use shared library
//!
//! ### 2. Service Dependencies
//! - [ ] Service-15 Notification: For alert notifications (optional, may use Kafka events)
//! - [ ] Service-17 Analytics: For analytics aggregation (optional, may use Kafka events)
//!
//! **Note**: Kafka Messaging service uses shared library `GrpcClientManager` for service clients.
//! Most Kafka operations are self-contained.

// Re-export specific client symbols from shared library
// Note: manager and grpc modules are private; use re-exports from this clients module
pub use usc_platform_shared::clients::{
    BlockchainClient, GrpcClientError, GrpcClientManager, ServiceClient,
};
// Re-export shared GrpcClient so application code can import via `crate::infrastructure::GrpcClient`
pub use usc_platform_shared::grpc::GrpcClient;
