//! Topic Management Models
//!
//! Domain models for topic management operations.
//!
//! ## TODO: Implementation Tasks
//!
//! ### 1. Topic Creation Models (`models.rs`)
//! - [ ] Define `CreateTopicRequest` with validation:
//!   - topic_name (required, valid format)
//!   - num_partitions (default 3, max 100)
//!   - replication_factor (default 3, max nodes)
//!   - config (retention_ms, cleanup_policy, compression_type)
//!   - cleanup_policy (delete, compact)
//! - [ ] Define `CreateTopicResponse` with topic metadata
//!
//! ### 2. Topic Configuration Models (`models.rs`)
//! - [ ] Define `TopicConfig`:
//!   - retention_ms (default 7 days, max 30 days)
//!   - retention_bytes (default unlimited)
//!   - cleanup_policy (delete or compact)
//!   - compression_type (none, gzip, snappy, lz4, zstd)
//!   - max_message_bytes (default 1MB)
//!   - min_insync_replicas (default 2)
//! - [ ] Define `UpdateTopicConfigRequest` for config updates
//!
//! ### 3. Topic Operations Models (`models.rs`)
//! - [ ] Define `ListTopicsRequest/Response`
//! - [ ] Define `GetTopicDetailsRequest/Response`
//! - [ ] Define `DeleteTopicRequest/Response`
//! - [ ] Define `DescribeTopicRequest/Response`
//!
//! ### 4. Topic Metadata Models (`models.rs`)
//! - [ ] Define `TopicMetadata`:
//!   - topic_name, num_partitions, replication_factor
//!   - partition_info (leader, replicas, isr)
//!   - config (retention, compression, etc.)
//!   - message_count, size_bytes
//!   - created_at, last_modified_at
//!
//! ### 5. Proto Conversions (`conversions.rs`)
//! - [ ] Implement topic config conversions
//! - [ ] Handle partition metadata conversions
//! - [ ] Convert compression type enums
//!
//! ### 6. Validation
//! - [ ] Validate topic name format (alphanumeric, dots, underscores, hyphens)
//! - [ ] Validate partition count (min 1, max 100)
//! - [ ] Validate replication factor (min 1, max cluster size)
//! - [ ] Validate retention settings (min 1 hour, max 30 days)

pub mod models;
// Conversions module - not re-exported to avoid ambiguous glob re-exports
// Conversions work via From/Into traits automatically

mod conversions;

pub use models::*;
