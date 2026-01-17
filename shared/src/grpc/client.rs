//! gRPC client setup
//!
//! Utilities for creating gRPC clients.

use super::pool::get_connection;
use tonic::transport::Channel;

/// gRPC client builder
pub struct GrpcClient;

impl GrpcClient {
    /// Create new gRPC client channel
    ///
    /// Uses connection pool to reuse connections when possible.
    pub async fn connect(addr: &str) -> Result<Channel, Box<dyn std::error::Error + Send + Sync>> {
        // Use connection pool for better performance
        get_connection(addr).await
    }

    /// Create new gRPC client channel (direct, bypasses pool)
    ///
    /// Use this when you need a fresh connection without caching.
    pub async fn connect_direct(
        addr: &str,
    ) -> Result<Channel, Box<dyn std::error::Error + Send + Sync>> {
        let endpoint = Channel::from_shared(addr.to_string()).map_err(
            |e| -> Box<dyn std::error::Error + Send + Sync> {
                Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("Invalid URI: {}", e),
                ))
            },
        )?;
        endpoint
            .connect()
            .await
            .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> {
                Box::new(std::io::Error::new(
                    std::io::ErrorKind::ConnectionRefused,
                    format!("Connection failed: {}", e),
                ))
            })
    }
}
