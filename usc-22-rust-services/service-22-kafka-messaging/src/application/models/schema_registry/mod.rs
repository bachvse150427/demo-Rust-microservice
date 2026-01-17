//! Schema Registry Models
//!
//! Domain models for schema registry operations.
//!
//! ## TODO: Implementation Tasks
//!
//! ### 1. Schema Registration Models (`models.rs`)
//! - [ ] Define `RegisterSchemaRequest`:
//!   - subject (topic-key or topic-value)
//!   - schema_type (AVRO, PROTOBUF, JSON)
//!   - schema_definition (string or JSON)
//!   - compatibility_level (BACKWARD, FORWARD, FULL, NONE)
//! - [ ] Define `RegisterSchemaResponse`:
//!   - schema_id (unique ID)
//!   - version (schema version number)
//!   - subject, schema_type
//!
//! ### 2. Schema Retrieval Models (`models.rs`)
//! - [ ] Define `GetSchemaRequest`:
//!   - schema_id or (subject + version)
//! - [ ] Define `GetSchemaResponse`:
//!   - schema_id, subject, version
//!   - schema_definition (full schema)
//!   - compatibility_level
//!   - created_at, updated_at
//!
//! ### 3. Schema Validation Models (`models.rs`)
//! - [ ] Define `ValidateSchemaRequest`:
//!   - schema_definition (to validate)
//!   - schema_type (AVRO, PROTOBUF, JSON)
//!   - subject (for compatibility check)
//! - [ ] Define `ValidateSchemaResponse`:
//!   - valid (true/false)
//!   - compatibility_errors (if any)
//!   - parsing_errors (if any)
//!
//! ### 4. Schema Evolution Models (`models.rs`)
//! - [ ] Define `SchemaCompatibilityLevel`:
//!   - BACKWARD (consumers can read new with old schema)
//!   - FORWARD (consumers can read old with new schema)
//!   - FULL (both backward and forward)
//!   - NONE (no compatibility checks)
//! - [ ] Define `CheckCompatibilityRequest/Response`
//!
//! ### 5. Schema Metadata Models (`models.rs`)
//! - [ ] Define `SchemaMetadata`:
//!   - schema_id, subject, version
//!   - schema_type, compatibility_level
//!   - references_count (schemas referencing this)
//!   - usage_count (messages using this schema)
//!   - created_at, created_by
//!
//! ### 6. Proto Conversions (`conversions.rs`)
//! - [ ] Implement schema request/response conversions
//! - [ ] Handle schema definition (string/JSON) properly
//! - [ ] Convert schema type and compatibility enums
//!
//! ### 7. Validation
//! - [ ] Validate schema definition syntax (JSON, Avro, Protobuf)
//! - [ ] Validate subject naming conventions
//! - [ ] Validate compatibility rules enforcement

pub mod models;
// Conversions module - not re-exported to avoid ambiguous glob re-exports
// Conversions work via From/Into traits automatically
#[allow(dead_code)]
mod conversions;

pub use models::*;
