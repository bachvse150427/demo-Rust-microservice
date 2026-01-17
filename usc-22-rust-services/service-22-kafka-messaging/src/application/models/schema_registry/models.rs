//! Schema Registry Domain Models
//!
//! Domain models matching generated proto types EXACTLY.

use prost_types::Timestamp;
use std::collections::HashMap;

// ============================================================================
// Request Types - Match Generated Proto EXACTLY
// ============================================================================

/// Register schema request
#[derive(Debug, Clone, PartialEq)]
pub struct RegisterSchemaRequest {
    pub correlation_id: Vec<u8>, // ✅ Match proto: Vec<u8> (UUID v7)
    pub subject: String,         // ✅ Match proto: String
    pub schema: String,          // ✅ Match proto: String
    pub schema_type: i32,        // ✅ Match proto: i32 (NOT enum)
    pub references: Vec<String>, // ✅ Match proto: Vec<String>
    pub description: String,     // ✅ Match proto: String
    pub owner_service: String,   // ✅ Match proto: String
    pub metadata: HashMap<String, String>, // ✅ Match proto: HashMap
    pub compatibility_level: i32, // ✅ Match proto: i32 (NOT enum)
    pub schema_uuid: Vec<u8>,    // ✅ Match proto: Vec<u8> (UUID v7)
    pub user_id: Vec<u8>,        // ✅ Match proto: Vec<u8> (UUID v7)
}

/// Get schema request
#[derive(Debug, Clone, PartialEq)]
pub struct GetSchemaRequest {
    pub correlation_id: Vec<u8>, // ✅ Match proto: Vec<u8> (UUID v7)
    pub subject: String,         // ✅ Match proto: String
    pub version: i32,            // ✅ Match proto: i32
    pub schema_id: i32,          // ✅ Match proto: i32
    pub include_metadata: bool,  // ✅ Match proto: bool
}

/// List schemas request
#[derive(Debug, Clone, PartialEq)]
pub struct ListSchemasRequest {
    pub correlation_id: Vec<u8>, // ✅ Match proto: Vec<u8> (UUID v7)
    pub pattern: String,         // ✅ Match proto: String
    pub owner_service: String,   // ✅ Match proto: String
    pub schema_type: i32,        // ✅ Match proto: i32 (NOT enum)
    pub include_deleted: bool,   // ✅ Match proto: bool
}

/// Delete schema request
#[derive(Debug, Clone, PartialEq)]
pub struct DeleteSchemaRequest {
    pub correlation_id: Vec<u8>, // ✅ Match proto: Vec<u8> (UUID v7)
    pub subject: String,         // ✅ Match proto: String
    pub version: i32,            // ✅ Match proto: i32
    pub permanent: bool,         // ✅ Match proto: bool
    pub reason: String,          // ✅ Match proto: String
    pub user_id: Vec<u8>,        // ✅ Match proto: Vec<u8> (UUID v7)
}

/// Check schema compatibility request
#[derive(Debug, Clone, PartialEq)]
pub struct CheckSchemaCompatibilityRequest {
    pub correlation_id: Vec<u8>,  // ✅ Match proto: Vec<u8> (UUID v7)
    pub subject: String,          // ✅ Match proto: String
    pub schema: String,           // ✅ Match proto: String
    pub schema_type: i32,         // ✅ Match proto: i32 (NOT enum)
    pub references: Vec<String>,  // ✅ Match proto: Vec<String>
    pub compatibility_level: i32, // ✅ Match proto: i32 (NOT enum)
}

// ============================================================================
// Domain Models - Match Generated Proto EXACTLY
// ============================================================================

/// Schema information
#[derive(Debug, Clone, PartialEq)]
pub struct SchemaInfo {
    pub schema_id: i32,                    // ✅ Match proto: i32
    pub subject: String,                   // ✅ Match proto: String
    pub version: i32,                      // ✅ Match proto: i32
    pub schema: String,                    // ✅ Match proto: String
    pub schema_type: i32,                  // ✅ Match proto: i32 (NOT enum)
    pub references: Vec<String>,           // ✅ Match proto: Vec<String>
    pub description: String,               // ✅ Match proto: String
    pub owner_service: String,             // ✅ Match proto: String
    pub metadata: HashMap<String, String>, // ✅ Match proto: HashMap
    pub compatibility_level: i32,          // ✅ Match proto: i32 (NOT enum)
    pub status: i32,                       // ✅ Match proto: i32 (NOT enum)
    pub created_at: Option<Timestamp>,     // ✅ Match proto: Option<Timestamp>
    pub updated_at: Option<Timestamp>,     // ✅ Match proto: Option<Timestamp>
    pub schema_uuid: Vec<u8>,              // ✅ Match proto: Vec<u8> (UUID v7)
}

/// Schema references (for schema_registry.refs field)
#[derive(Debug, Clone, PartialEq)]
pub struct SchemaReferences {
    pub references: Vec<String>,
}

/// Schema metadata (for schema_registry.metadata field)
#[derive(Debug, Clone, PartialEq)]
pub struct SchemaMetadata {
    pub metadata: HashMap<String, String>,
}

// ============================================================================
// Request/Response Data Types (NOT proto Response, just Data)
// ============================================================================

/// Data returned by register_schema service method
#[derive(Debug, Clone)]
pub struct RegisterSchemaData {
    pub schema_id: i32,                   // ✅ Match proto: i32
    pub version: i32,                     // ✅ Match proto: i32
    pub schema_uuid: Vec<u8>,             // ✅ Match proto: Vec<u8>
    pub registered_at: Option<Timestamp>, // ✅ Match proto: Option<Timestamp>
    pub schema_info: Option<SchemaInfo>,  // ✅ Match proto: Option<SchemaInfo>
}

/// Data returned by get_schema service method
#[derive(Debug, Clone)]
pub struct GetSchemaData {
    pub schema_info: Option<SchemaInfo>, // ✅ Match proto: Option<SchemaInfo>
    pub schema: String,                  // ✅ Match proto: String
    pub version: i32,                    // ✅ Match proto: i32
    pub schema_id: i32,                  // ✅ Match proto: i32
    pub schema_type: i32,                // ✅ Match proto: i32 (NOT enum)
    pub references: Vec<String>,         // ✅ Match proto: Vec<String>
    pub metadata: HashMap<String, String>, // ✅ Match proto: HashMap
    pub created_at: Option<Timestamp>,   // ✅ Match proto: Option<Timestamp>
    pub schema_uuid: Vec<u8>,            // ✅ Match proto: Vec<u8>
}

/// Data returned by list_schemas service method
#[derive(Debug, Clone)]
pub struct ListSchemasData {
    pub schemas: Vec<SchemaInfo>, // ✅ Match proto: Vec<SchemaInfo>
    pub total_count: i32,         // ✅ Match proto: i32
}

/// Data returned by delete_schema service method
#[derive(Debug, Clone, Copy)]
pub struct DeleteSchemaData {
    pub success: bool,                 // ✅ Match proto: bool
    pub deleted_at: Option<Timestamp>, // ✅ Match proto: Option<Timestamp>
}

/// Data returned by check_compatibility service method
#[derive(Debug, Clone)]
pub struct CheckSchemaCompatibilityData {
    pub compatible: bool,         // ✅ Match proto: bool
    pub errors: Vec<String>,      // ✅ Match proto: Vec<String>
    pub compatibility_level: i32, // ✅ Match proto: i32 (NOT enum)
}

// ============================================================================
// Request Validation
// ============================================================================

impl RegisterSchemaRequest {
    pub fn validate(&self) -> crate::infrastructure::Result<()> {
        if self.subject.is_empty() {
            return Err(crate::infrastructure::Error::new(
                crate::infrastructure::ErrorCode::InvalidInput,
                "subject is required",
            ));
        }
        if self.schema.is_empty() {
            return Err(crate::infrastructure::Error::new(
                crate::infrastructure::ErrorCode::InvalidInput,
                "schema is required",
            ));
        }
        Ok(())
    }
}

impl GetSchemaRequest {
    pub fn validate(&self) -> crate::infrastructure::Result<()> {
        if self.subject.is_empty() {
            return Err(crate::infrastructure::Error::new(
                crate::infrastructure::ErrorCode::InvalidInput,
                "subject is required",
            ));
        }
        Ok(())
    }
}

impl ListSchemasRequest {
    pub fn validate(&self) -> crate::infrastructure::Result<()> {
        // No validation needed - all fields are optional
        Ok(())
    }
}

impl DeleteSchemaRequest {
    pub fn validate(&self) -> crate::infrastructure::Result<()> {
        if self.subject.is_empty() {
            return Err(crate::infrastructure::Error::new(
                crate::infrastructure::ErrorCode::InvalidInput,
                "subject is required",
            ));
        }
        Ok(())
    }
}

impl CheckSchemaCompatibilityRequest {
    pub fn validate(&self) -> crate::infrastructure::Result<()> {
        if self.subject.is_empty() {
            return Err(crate::infrastructure::Error::new(
                crate::infrastructure::ErrorCode::InvalidInput,
                "subject is required",
            ));
        }
        if self.schema.is_empty() {
            return Err(crate::infrastructure::Error::new(
                crate::infrastructure::ErrorCode::InvalidInput,
                "schema is required",
            ));
        }
        Ok(())
    }
}
