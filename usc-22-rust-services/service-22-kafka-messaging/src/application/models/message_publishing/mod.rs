//! Message Publishing Models
//!
//! Domain models for message publishing operations.
//!
//! ## TODO: Implementation Tasks
//!
//! ### 1. Publishing Request Models (`models.rs`)
//! - [ ] Define `PublishMessageRequest` with validation:
//!   - topic (required, non-empty)
//!   - key (required for partitioning)
//!   - value (message payload bytes)
//!   - headers (metadata key-value pairs)
//!   - partition (optional, -1 for auto)
//!   - correlation_id (for request tracking)
//!   - source_service (service identifier)
//! - [ ] Define `PublishBatchRequest` for bulk publishing
//! - [ ] Define `PublishJSONMessageRequest` for JSON payloads
//! - [ ] Define `PublishWithHeadersRequest` for metadata-rich messages
//!
//! ### 2. Publishing Response Models (`models.rs`)
//! - [ ] Define `PublishMessageResponse`:
//!   - message_id (Kafka offset + partition)
//!   - offset (Kafka offset)
//!   - partition (assigned partition)
//!   - published_at (timestamp)
//!   - success status
//! - [ ] Define `PublishBatchResponse` with per-message results
//!
//! ### 3. Proto Conversions (`conversions.rs`)
//! - [ ] Implement `From<proto::PublishMessageRequest>` → domain
//! - [ ] Implement `From<domain>` → `proto::PublishMessageResponse`
//! - [ ] Handle timestamp conversions (chrono ↔ prost_types)
//! - [ ] Handle bytes payload serialization
//!
//! ### 4. Validation
//! - [ ] Validate topic name format (alphanumeric, dots, underscores)
//! - [ ] Validate message size (max 1MB default, configurable)
//! - [ ] Validate batch size (max 1000 messages per batch)
//! - [ ] Validate headers (max 100 headers, max 1KB per header)
//!
//! ### 5. Serialization
//! - [ ] Support multiple payload formats:
//!   - Raw bytes (default)
//!   - JSON (with validation)
//!   - Protocol Buffers (schema validation)
//!   - Avro (schema registry integration)

pub mod models;
// Conversions module - not re-exported to avoid ambiguous glob re-exports
// Conversions work via From/Into traits automatically
#[allow(dead_code)]
mod conversions;

pub use models::*;
