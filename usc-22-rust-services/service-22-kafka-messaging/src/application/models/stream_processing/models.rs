//! Stream Processing Domain Models
//!
//! Domain models matching generated proto types EXACTLY.
//! NO custom types, NO logic in conversions (00-CORE.md).

use prost_types::Timestamp;
use std::collections::HashMap;

use crate::infrastructure::{validate_topic_name, Error, ErrorCode, Result};

// ============================================================================
// Request Types
// ============================================================================

/// Create stream processor request
#[derive(Debug, Clone, PartialEq)]
pub struct CreateStreamProcessorRequest {
    pub correlation_id: Vec<u8>,
    pub processor_name: String,
    pub description: String,
    pub input_topic: String,
    pub output_topic: String,
    pub processor_type: i32,
    pub processor_config: String,
    pub owner_service: String,
    pub parameters: HashMap<String, String>,
    pub parallelism: i32,
    pub state_store: String,
    pub dependencies: Vec<String>,
    pub processor_id: Vec<u8>,
    pub user_id: Vec<u8>,
}

/// Delete stream processor request
#[derive(Debug, Clone, PartialEq)]
pub struct DeleteStreamProcessorRequest {
    pub correlation_id: Vec<u8>,
    pub processor_id: Vec<u8>,
    pub force: bool,
    pub reason: Option<String>,
    pub user_id: Vec<u8>,
}

/// List stream processors request
#[derive(Debug, Clone, PartialEq)]
pub struct ListStreamProcessorsRequest {
    pub correlation_id: Vec<u8>,
    pub pattern: String,
    pub owner_service: Option<String>,
    pub status: i32,
    pub include_inactive: bool,
}

/// Get stream processor status request
#[derive(Debug, Clone, PartialEq)]
pub struct GetStreamProcessorStatusRequest {
    pub correlation_id: Vec<u8>,
    pub processor_id: Vec<u8>,
    pub include_metrics: bool,
    pub include_logs: bool,
}

// ============================================================================
// Domain Models
// ============================================================================

/// Stream processor information
#[derive(Debug, Clone, PartialEq)]
pub struct StreamProcessorInfo {
    pub processor_id: Vec<u8>,
    pub processor_name: String,
    pub description: String,
    pub input_topic: String,
    pub output_topic: String,
    pub processor_type: i32,
    pub processor_config: String,
    pub owner_service: String,
    pub parameters: HashMap<String, String>,
    pub parallelism: i32,
    pub state_store: String,
    pub dependencies: Vec<String>,
    pub status: i32,
    pub created_at: Option<Timestamp>,
    pub updated_at: Option<Timestamp>,
}

/// Stream processor status information
#[derive(Debug, Clone, PartialEq)]
pub struct StreamProcessorStatusInfo {
    pub status: i32,
    pub message: String,
    pub running_instances: i32,
    pub total_instances: i32,
    pub last_heartbeat: Option<Timestamp>,
    pub error_message: String,
    pub running_instances_list: Vec<String>,
}

/// Stream processor metrics
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct StreamProcessorMetrics {
    pub messages_processed: i64,
    pub messages_failed: i64,
    pub messages_per_second: f64,
    pub bytes_per_second: f64,
    pub processing_latency_ms: f64,
    pub error_rate: f64,
    pub state_size_bytes: i64,
    pub last_processed: Option<Timestamp>,
}

/// Stream processor log
#[derive(Debug, Clone, PartialEq)]
pub struct StreamProcessorLog {
    pub level: i32,
    pub message: String,
    pub timestamp: Option<Timestamp>,
    pub instance_id: Vec<u8>,
    pub context: std::collections::HashMap<String, String>,
}

/// Processor parameters (for stream_processors.parameters field)
#[derive(Debug, Clone, PartialEq)]
pub struct ProcessorParameters {
    pub parameters: HashMap<String, String>,
}

/// Processor dependencies (for stream_processors.dependencies field)
#[derive(Debug, Clone, PartialEq)]
pub struct ProcessorDependencies {
    pub dependencies: Vec<String>,
}

// ============================================================================
// Request/Response Data Types
// ============================================================================

/// Data returned by create_stream_processor service method
#[derive(Debug, Clone)]
pub struct CreateStreamProcessorData {
    pub processor_id: Vec<u8>,
    pub created_at: Option<Timestamp>,
    pub processor_info: Option<StreamProcessorInfo>,
}

/// Data returned by delete_stream_processor service method
#[derive(Debug, Clone, Copy)]
pub struct DeleteStreamProcessorData {
    pub success: bool,
    pub deleted_at: Option<Timestamp>,
}

/// Data returned by list_stream_processors service method
#[derive(Debug, Clone)]
pub struct ListStreamProcessorsData {
    pub processors: Vec<StreamProcessorInfo>,
    pub total_count: i32,
}

/// Data returned by get_stream_processor_status service method
#[derive(Debug, Clone)]
pub struct GetStreamProcessorStatusData {
    pub processor_info: Option<StreamProcessorInfo>,
    pub status: Option<StreamProcessorStatusInfo>,
    pub metrics: Option<StreamProcessorMetrics>,
    pub logs: Vec<StreamProcessorLog>,
}

// ============================================================================
// Request Validation Methods
// ============================================================================

impl CreateStreamProcessorRequest {
    pub fn validate(&self) -> Result<()> {
        if self.processor_name.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "processor_name is required",
            ));
        }
        validate_topic_name(&self.input_topic)?;
        validate_topic_name(&self.output_topic)?;
        Ok(())
    }
}

impl DeleteStreamProcessorRequest {
    pub fn validate(&self) -> Result<()> {
        if self.processor_id.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "processor_id is required",
            ));
        }
        Ok(())
    }
}

impl GetStreamProcessorStatusRequest {
    pub fn validate(&self) -> Result<()> {
        if self.processor_id.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "processor_id is required",
            ));
        }
        Ok(())
    }
}

impl ListStreamProcessorsRequest {
    pub fn validate(&self) -> Result<()> {
        Ok(())
    }
}
