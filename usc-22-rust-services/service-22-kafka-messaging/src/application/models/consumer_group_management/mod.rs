//! Consumer Group Management Models
//!
//! Domain models for consumer group management operations.
//!
//! ## TODO: Implementation Tasks
//!
//! ### 1. Consumer Group Models (`models.rs`)
//! - [ ] Define `CreateConsumerGroupRequest`:
//!   - group_id (required, unique identifier)
//!   - topics (subscribed topics list)
//!   - config (session_timeout_ms, heartbeat_interval_ms)
//!   - assignment_strategy (range, roundrobin, sticky)
//! - [ ] Define `ConsumerGroupMetadata`:
//!   - group_id, state (stable, rebalancing, dead)
//!   - members (consumer instances)
//!   - assigned_partitions per member
//!   - coordinator_id
//!
//! ### 2. Consumer Group Operations Models (`models.rs`)
//! - [ ] Define `ListConsumerGroupsRequest/Response`
//! - [ ] Define `GetConsumerGroupDetailsRequest/Response`
//! - [ ] Define `DeleteConsumerGroupRequest/Response`
//! - [ ] Define `ResetConsumerGroupOffsetsRequest/Response`
//!
//! ### 3. Consumer Member Models (`models.rs`)
//! - [ ] Define `ConsumerMember`:
//!   - member_id, client_id, host
//!   - assigned_partitions (topic + partition list)
//!   - last_heartbeat (timestamp)
//!   - status (active, inactive, rebalancing)
//!
//! ### 4. Rebalancing Models (`models.rs`)
//! - [ ] Define `RebalanceEvent`:
//!   - group_id, generation_id
//!   - members_before, members_after
//!   - partition_assignments
//!   - rebalance_duration_ms
//!
//! ### 5. Proto Conversions (`conversions.rs`)
//! - [ ] Implement consumer group conversions
//! - [ ] Handle member metadata conversions
//! - [ ] Convert partition assignments
//!
//! ### 6. Validation
//! - [ ] Validate group_id format (alphanumeric, dots, underscores, hyphens)
//! - [ ] Validate session timeout (min 6s, max 300s)
//! - [ ] Validate heartbeat interval (min 1s, max session_timeout/3)

pub mod models;
// Conversions module - not re-exported to avoid ambiguous glob re-exports
// Conversions work via From/Into traits automatically

mod conversions;

pub use models::*;
