//! Event Sourcing Repository
//!
//! Data access layer for event store operations.

pub mod repository;

pub use repository::{EventSourcingRepository, StoreEventParams};
