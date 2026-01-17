//! Object storage support
//!
//! Provides object storage clients for MinIO/S3-compatible storage.

pub mod minio;

// Re-export commonly used types (wildcard)
pub use minio::*;
