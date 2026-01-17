//! Database
//!
//! Re-export database components from shared library.
//!
//! ## TODO: Implementation Tasks
//!
//! ### 1. Core Databases (Required)
//! - [x] Use `usc_platform_shared::ScyllaDBPool` for ScyllaDB
//!   - Store topic metadata, schema metadata
//!   - Store dead letter queue metadata
//!   - Store event sourcing metadata
//! - [ ] Use `usc_platform_shared::database::redis::RedisPool` for Redis
//!   - Cache topic configurations
//!   - Cache schema metadata
//!   - Cache message metadata
//!
//! ### 2. ClickHouse for Analytics (Required)
//! - [ ] Use `usc_platform_shared::database::clickhouse::ClickHousePool` for ClickHouse
//!   - Store message throughput analytics
//!   - Store latency analytics
//!   - Store event streaming analytics
//!
//! **Note**: Kafka Messaging service uses ScyllaDB for metadata, Redis for cache, ClickHouse for analytics.

// Re-export specific database symbols from shared library
// Re-export specific database symbols from shared library
pub use usc_platform_shared::database::clickhouse::ClickHousePool;
pub use usc_platform_shared::database::redis::RedisPool;
pub use usc_platform_shared::database::ScyllaDBPool;
