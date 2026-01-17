//! gRPC server setup
//!
//! Utilities for setting up gRPC servers.

use tonic::transport::Server;

/// gRPC server builder
pub struct GrpcServer;

impl GrpcServer {
    /// Create new gRPC server builder
    pub fn builder() -> Server {
        Server::builder()
    }
}
