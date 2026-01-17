//! Client utilities
//!
//! gRPC client management, client pools, and service-to-service communication.

pub mod grpc;
pub mod manager;

// Re-export commonly used types
pub use grpc::*;
pub use manager::*;
