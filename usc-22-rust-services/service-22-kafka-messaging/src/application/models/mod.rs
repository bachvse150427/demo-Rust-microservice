//! Domain Models
//!
//! Domain entities, DTOs, and value objects shared between Business and Repository layers.
//! All models match generated proto types EXACTLY (00-CORE.md).

// Domain models matching proto file names
pub mod consumer_group_management;
pub mod event_sourcing;
pub mod message_consumption;
pub mod message_publishing;
pub mod monitoring;
pub mod schema_registry;
pub mod service_communication;
pub mod stream_processing;
pub mod topic_management;

// NOTE: Models layer does NOT re-export types (different from business/handlers/repository)
// Reason: Each service module contains many types (Request, Data, Domain models)
// Users import with wildcard: use crate::application::models::topic_management::*;
// This is different from business/handlers/repository which export single types
