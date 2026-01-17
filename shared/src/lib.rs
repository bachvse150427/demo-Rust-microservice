//! USC Platform Shared Library
//!
//! Common functionality for all 23 USC microservices.

pub mod auth;
pub mod cache;
pub mod clients;
pub mod config;
pub mod constants;
pub mod database;
pub mod errors;
pub mod grpc;
pub mod health;
pub mod kafka;
pub mod logging;
pub mod metrics;
pub mod middleware;
pub mod notifications;
pub mod payments;
pub mod security;
pub mod state;
pub mod storage;
pub mod testing;
pub mod tracing;
pub mod utils;
pub mod validation;

// Re-export commonly used types
pub use errors::{Error, Result};
