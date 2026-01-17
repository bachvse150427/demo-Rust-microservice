//! Message Consumption Repository
//!
//! Data access layer for message consumption operations.

pub mod repository;

pub use repository::{DLQMessageRepository, MessageConsumptionRepository};
