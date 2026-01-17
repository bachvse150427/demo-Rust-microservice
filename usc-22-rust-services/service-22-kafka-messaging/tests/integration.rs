//! Integration tests entry point
//!
//! Run with:
//! ```bash
//! INTEGRATION_TESTS=true cargo test --test integration -- --ignored
//! ```

#[path = "integration/grpc/mod.rs"]
mod grpc;

#[path = "integration/kafka/mod.rs"]
mod kafka;

#[path = "integration/repository/mod.rs"]
mod repository;

#[path = "helpers/mod.rs"]
pub mod helpers;
