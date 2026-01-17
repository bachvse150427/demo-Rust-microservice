//! Stream Processing Models
//!
//! Domain models for stream processing operations.
//!
//! ## TODO: Implementation Tasks
//!
//! ### 1. Stream Processing Request Models (`models.rs`)
//! - [ ] Define `CreateStreamRequest`:
//!   - stream_id (unique identifier)
//!   - source_topics (input topics)
//!   - sink_topic (output topic)
//!   - processing_logic (transformation function)
//!   - windowing_config (tumbling, sliding, session windows)
//!   - parallelism (degree of parallelism)
//! - [ ] Define `StartStreamRequest/StopStreamRequest`
//!
//! ### 2. Windowing Configuration Models (`models.rs`)
//! - [ ] Define `WindowConfig`:
//!   - window_type (TUMBLING, SLIDING, SESSION)
//!   - size_ms (window size)
//!   - slide_ms (for sliding windows)
//!   - grace_period_ms (late data tolerance)
//! - [ ] Define `WindowedMessage` with window metadata
//!
//! ### 3. Stream State Models (`models.rs`)
//! - [ ] Define `StreamState`:
//!   - stream_id, status (running, stopped, failed)
//!   - input_rate (messages/sec)
//!   - output_rate (messages/sec)
//!   - lag (consumer lag per partition)
//!   - error_count, last_error
//! - [ ] Define `GetStreamStateRequest/Response`
//!
//! ### 4. Aggregation Models (`models.rs`)
//! - [ ] Define `AggregationConfig`:
//!   - aggregation_type (COUNT, SUM, AVG, MIN, MAX)
//!   - group_by_fields (fields to group by)
//!   - window_config (windowing settings)
//! - [ ] Define `AggregationResult` with computed values
//!
//! ### 5. Proto Conversions (`conversions.rs`)
//! - [ ] Implement stream config conversions
//! - [ ] Handle window config conversions
//! - [ ] Convert aggregation settings
//!
//! ### 6. Validation
//! - [ ] Validate stream_id uniqueness
//! - [ ] Validate window size (min 1s, max 1 hour)
//! - [ ] Validate parallelism (1-100 range)

pub mod models;
// Conversions module - not re-exported to avoid ambiguous glob re-exports
// Conversions work via From/Into traits automatically
#[allow(dead_code)]
mod conversions;

pub use models::*;
