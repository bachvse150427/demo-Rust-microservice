//! Constants
//!
//! Service constants: ports, chain IDs, and other configuration constants.
//!
//! ## TODO: Implementation Tasks
//!
//! ### 1. Port Constants
//! - [ ] Use `usc_platform_shared::constants::ports::*` directly
//! - [ ] Service-22 Kafka Messaging ports:
//!   - gRPC API: Port 8022 (SERVICE_22_PORT)
//!   - Metrics: Port 9022 (SERVICE_22_METRICS_PORT)
//!   - Health: Port 8080 (HEALTH_PORT)
//!   - Kafka Broker: Port 9092 (external Kafka service)
//!   - Schema Registry: Port 8081 (external Schema Registry service)
//!   - ClickHouse: Port 8123 (external ClickHouse service)
//!
//! **Note**: Kafka Messaging service uses shared library constants.

// Re-export specific constants from shared library
pub use usc_platform_shared::constants::chain::{
    CHAIN_ID, TOKEN_DECIMALS, TOKEN_NAME, TOKEN_SYMBOL,
};

pub use usc_platform_shared::constants::ports::{
    PORT_KAFKA_MESSAGING, PORT_PROMETHEUS, PORT_REDIS, PORT_REDIS_CLUSTER, PORT_RTMP,
    PORT_SCYLLADB, PORT_WEBSOCKET_SOCIAL,
};
