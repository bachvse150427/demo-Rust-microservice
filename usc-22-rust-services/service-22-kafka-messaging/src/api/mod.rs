//! API Layer
//!
//! Entry point for all API protocols (gRPC, REST).
//!
//! ## Module Structure
//!
//! - `grpc`: gRPC API implementation (primary protocol)
//!   - `client`: gRPC client creation and connection pooling
//!   - `interceptors`: Opaque Token auth, rate limiting, metrics
//!   - `server`: Main gRPC server with 7 Kafka services
//!   - `mod`: Public API exports and documentation
//!
//! ## Architecture
//!
//! - **Protocol**: gRPC-only (Tonic 0.12, Prost 0.13)
//! - **Services**: 7 Kafka messaging services
//! - **Security**: Opaque Token authentication (≥32 chars), rate limiting per-method
//! - **Observability**: Structured logging, Prometheus metrics, health checks
//! - **Performance**: Connection pooling, concurrency limits, keepalive tuning
//!
//! ## Lifecycle
//!
//! 1. `Application` creates `GrpcServer` with all handlers
//! 2. `GrpcServer::start_with_handlers()` initializes server
//! 3. Combined interceptor handles auth/rate-limiting for all requests
//! 4. Health service and reflection endpoints available for diagnostics
//!
//! See `server.rs` for detailed implementation and configuration options.

pub mod grpc;

pub use grpc::{GrpcServer, ServerConfig};
