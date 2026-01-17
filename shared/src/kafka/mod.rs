//! Kafka messaging utilities
//!
//! Producer, consumer, admin client, CLI wrapper, and schema registry.

pub mod admin;
pub mod cli;
pub mod consumer;
pub mod pool;
pub mod producer;
pub mod schema_registry;

// Re-export commonly used types
pub use admin::*;
pub use cli::*;
pub use consumer::*;
pub use pool::*;
pub use producer::*;
pub use schema_registry::*;
