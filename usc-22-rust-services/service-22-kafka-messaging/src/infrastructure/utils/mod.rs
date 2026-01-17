//! Utilities
//!
//! Common utility functions: validation, formatting, UUID helpers, correlation ID.
//!
//! ## Service-22 Specific Utilities (Kafka-specific)
//!
//! ### Kafka-Specific Validation
//! - [x] `validate_topic_name()` - Topic name rules
//! - [x] `validate_partition_count()` - Partition limits
//! - [x] `validate_replication_factor()` - Replication limits
//!
//! ## Shared Utilities (from usc_platform_shared)
//!
//! ### Correlation ID Management
//! - [x] `ensure_correlation_id()` - Generate if empty
//! - [x] `generate_correlation_id()` - New UUID v7
//!
//! ### Generic Validation
//! - [x] `validate_message_payload()` - Payload size limits
//! - [x] `validate_service_name()` - Service name format
//!
//! **Note**: Generic utilities moved to shared library for reuse across all services.

// Service-22 Kafka-specific utilities
pub mod validation;

// Re-export Kafka-specific utilities (including service name validation)
pub use validation::{
    validate_partition_count, validate_replication_factor, validate_service_name,
    validate_target_service, validate_topic_name,
};

// Re-export ALL utils symbols from shared library (EXCEPT validate_service_name - we have local version)
// This includes: correlation ID, validation, formatting, UUID v7, and timestamp utilities
pub use usc_platform_shared::utils::{
    // Timestamp utilities
    dt_to_ts,
    // Correlation ID utilities (moved to shared)
    ensure_correlation_id,
    // Formatting utilities
    format_bytes,
    format_duration,
    generate_correlation_id,
    // UUID v7 utilities (16-byte binary format for optimal storage)
    generate_uuid_v7_bytes,
    generate_uuid_v7_string,
    is_empty_uuid_bytes,
    is_valid_uuid_bytes,
    is_valid_uuid_string,
    millis_to_timestamp,
    option_uuid_string_to_bytes,
    prost_timestamp_to_millis,
    try_uuid_bytes_to_string,
    try_uuid_string_to_bytes,
    ts_to_dt,
    uuid_bytes_to_option_string,
    uuid_bytes_to_string,
    uuid_bytes_vec_to_strings,
    uuid_string_to_bytes,
    uuid_strings_to_bytes_vec,
    // Validation utilities (generic) - NOTE: validate_service_name is local, not from shared
    validate_email,
    validate_message_payload,
    validate_token_secret,
    validate_uuid,
};
