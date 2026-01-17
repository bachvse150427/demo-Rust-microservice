//! Message Consumption Models
//!
//! Domain models for message consumption operations.
//!
//! ## TODO: Implementation Tasks
//!
//! ### 1. Consumption Request Models (`models.rs`)
//! - [ ] Define `ConsumeMessageRequest`:
//!   - topic (required)
//!   - consumer_group (required)
//!   - partition (optional, -1 for all)
//!   - offset (optional, -1 for latest)
//!   - max_messages (default 100, max 1000)
//!   - timeout_ms (default 5000ms)
//! - [ ] Define `ConsumeFromOffsetRequest` for offset-based consumption
//! - [ ] Define `ConsumeLatestRequest` for latest messages
//!
//! ### 2. Consumption Response Models (`models.rs`)
//! - [ ] Define `ConsumedMessage`:
//!   - message_id, topic, partition, offset
//!   - key, value (bytes)
//!   - headers (metadata)
//!   - timestamp (message timestamp)
//!   - lag (consumer lag)
//! - [ ] Define `ConsumeMessageResponse` with message list
//!
//! ### 3. Offset Management Models (`models.rs`)
//! - [ ] Define `CommitOffsetRequest`:
//!   - consumer_group, topic, partition, offset
//!   - metadata (optional commit metadata)
//! - [ ] Define `GetConsumerOffsetRequest/Response`
//! - [ ] Define `ResetConsumerOffsetRequest`
//!
//! ### 4. Consumer Lag Models (`models.rs`)
//! - [ ] Define `ConsumerLag`:
//!   - topic, partition, consumer_group
//!   - current_offset, latest_offset, lag
//!   - estimated_time_lag_ms
//!
//! ### 5. Proto Conversions (`conversions.rs`)
//! - [ ] Implement consumption request conversions
//! - [ ] Handle message payload (bytes) properly
//! - [ ] Convert offset and lag information
//! - [ ] Handle consumer group metadata
//!
//! ### 6. Validation
//! - [ ] Validate topic exists
//! - [ ] Validate consumer group format
//! - [ ] Validate max_messages (1-1000 range)
//! - [ ] Validate timeout (100ms-60s range)

pub mod models;
// Conversions module - not re-exported to avoid ambiguous glob re-exports
// Conversions work via From/Into traits automatically
#[allow(dead_code)]
mod conversions;

pub use models::*;
