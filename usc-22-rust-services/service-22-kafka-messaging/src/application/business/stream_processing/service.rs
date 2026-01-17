//! Stream Processing Service
//!
//! Business logic for stream processing operations.

// External crates
use std::sync::Arc;
use std::time::Instant;

// Crate modules
use crate::application::{models::stream_processing::*, repository::StreamProcessingRepository};
use crate::infrastructure::{
    dt_to_ts, ensure_correlation_id, generate_uuid_v7_bytes, stream_processing_error, Error,
    ErrorCode, MetricsRegistry, Result,
};

/// Stream Processing Service
pub struct StreamProcessingService {
    repository: Arc<StreamProcessingRepository>,
    metrics: Arc<MetricsRegistry>,
}

impl StreamProcessingService {
    /// Create new stream processing service
    pub fn new(repository: Arc<StreamProcessingRepository>, metrics: Arc<MetricsRegistry>) -> Self {
        Self {
            repository,
            metrics,
        }
    }

    /// Create stream processor
    pub async fn create_stream_processor(
        &self,
        request: CreateStreamProcessorRequest,
    ) -> Result<CreateStreamProcessorData> {
        let start = Instant::now();

        // 1. Correlation ID (check empty then generate)
        let correlation_id = ensure_correlation_id(&request.correlation_id);

        // Logging
        tracing::info!(
            correlation_id = ?correlation_id,
            processor_name = %request.processor_name,
            processor_type = %request.processor_type,
            "Creating stream processor"
        );

        // Business validation (proto type - keep inline validation)
        if request.processor_name.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "processor_name is required",
            ));
        }
        if request.input_topic.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "input_topic is required",
            ));
        }
        if request.output_topic.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "output_topic is required",
            ));
        }
        if request.parallelism <= 0 {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "parallelism must be greater than 0",
            ));
        }

        // Generate processor ID
        let processor_id = generate_uuid_v7_bytes();

        // Timestamp (chrono)
        let created_at = Some(dt_to_ts(chrono::Utc::now()));

        // Create processor info from request
        let processor_info = StreamProcessorInfo {
            processor_id: processor_id.clone(),
            processor_name: request.processor_name.clone(),
            description: request.description.clone(),
            input_topic: request.input_topic.clone(),
            output_topic: request.output_topic.clone(),
            processor_type: request.processor_type,
            processor_config: request.processor_config.clone(),
            owner_service: request.owner_service.clone(),
            parameters: request.parameters.clone(),
            parallelism: request.parallelism,
            state_store: request.state_store.clone(),
            dependencies: request.dependencies.clone(),
            status: 1, // Active status (enum value 1)
            created_at,
            updated_at: None,
        };

        // Store processor in database
        self.repository.store_processor(&processor_info).await?;

        // Metrics
        self.metrics
            .record_duration("stream_processing.create_processor", start.elapsed());
        self.metrics.increment_counter(
            "processors_created_total",
            &[
                ("type", &request.processor_type.to_string()),
                ("name", &request.processor_name),
                ("status", "success"),
            ],
        );

        // Logging
        tracing::info!(
            correlation_id = ?correlation_id,
            processor_id = ?processor_id,
            "✓ Stream processor created"
        );

        Ok(CreateStreamProcessorData {
            processor_id,
            created_at,
            processor_info: Some(processor_info),
        })
    }

    /// Delete stream processor
    pub async fn delete_stream_processor(
        &self,
        request: DeleteStreamProcessorRequest,
    ) -> Result<DeleteStreamProcessorData> {
        let start = Instant::now();

        // 1. Correlation ID (check empty then generate)
        let correlation_id = ensure_correlation_id(&request.correlation_id);

        // Logging
        tracing::info!(
            correlation_id = ?correlation_id,
            processor_id = ?request.processor_id,
            "Deleting stream processor"
        );

        // Business validation
        if request.processor_id.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "processor_id is required",
            ));
        }

        // Check if processor exists
        let processor_exists = self
            .repository
            .get_processor(&request.processor_id)
            .await?
            .is_some();

        if !processor_exists {
            return Err(stream_processing_error(
                &String::from_utf8_lossy(&request.processor_id),
                &correlation_id,
                "Processor not found",
            ));
        }

        // Delete processor from database (soft delete)
        self.repository
            .delete_processor(&request.processor_id)
            .await?;

        // Timestamp (chrono)
        let deleted_at = Some(dt_to_ts(chrono::Utc::now()));

        // Metrics
        self.metrics
            .record_duration("stream_processing.delete_processor", start.elapsed());
        self.metrics
            .increment_counter("processors_deleted_total", &[("status", "success")]);

        // Logging
        tracing::info!(
            correlation_id = ?correlation_id,
            "✓ Stream processor deleted"
        );

        Ok(DeleteStreamProcessorData {
            success: true,
            deleted_at,
        })
    }

    /// List stream processors
    pub async fn list_stream_processors(
        &self,
        request: ListStreamProcessorsRequest,
    ) -> Result<ListStreamProcessorsData> {
        let start = Instant::now();

        // List processors from database
        let processors = self
            .repository
            .list_processors(
                if request.pattern.is_empty() {
                    None
                } else {
                    Some(&request.pattern)
                },
                request.owner_service.as_deref(),
            )
            .await?;

        let total_count = processors.len() as i32;

        // Metrics
        self.metrics
            .record_duration("stream_processing.list_processors", start.elapsed());
        self.metrics.increment_counter(
            "processors_listed_total",
            &[("count", &total_count.to_string()), ("status", "success")],
        );

        Ok(ListStreamProcessorsData {
            processors,
            total_count,
        })
    }

    /// Get stream processor status
    pub async fn get_stream_processor_status(
        &self,
        request: GetStreamProcessorStatusRequest,
    ) -> Result<GetStreamProcessorStatusData> {
        let start = Instant::now();

        // Extract correlation_id
        let correlation_id = ensure_correlation_id(&request.correlation_id);

        // Business validation
        if request.processor_id.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "processor_id is required",
            ));
        }

        // Get processor from repository
        let processor = self
            .repository
            .get_processor(&request.processor_id)
            .await?
            .ok_or_else(|| {
                stream_processing_error(
                    &String::from_utf8_lossy(&request.processor_id),
                    &correlation_id,
                    "Processor not found",
                )
            })?;

        // Build processor status from processor info
        // status field is i32 (enum value): 1=Active, 2=Paused, 3=Error, 4=Stopped
        let is_running = processor.status == 1; // Active status
        let running_instances = if is_running { processor.parallelism } else { 0 };

        // Generate running instance IDs based on processor_id and parallelism
        // Format: {processor_id_hex}-instance-{0..parallelism-1}
        let processor_id_hex = hex::encode(&processor.processor_id);
        let running_instances_list: Vec<String> = if is_running {
            (0..processor.parallelism)
                .map(|i| format!("{}-instance-{}", processor_id_hex, i))
                .collect()
        } else {
            vec![]
        };

        let processor_status = StreamProcessorStatusInfo {
            status: processor.status,
            message: format!(
                "Processor {} is {}",
                processor.processor_name,
                match processor.status {
                    1 => "active",
                    2 => "paused",
                    3 => "error",
                    4 => "stopped",
                    _ => "unknown",
                }
            ),
            running_instances,
            total_instances: processor.parallelism,
            last_heartbeat: processor.updated_at,
            error_message: if processor.status == 3 {
                format!("Processor {} is in error state", processor.processor_name)
            } else {
                String::new()
            },
            running_instances_list,
        };

        // Metrics
        self.metrics
            .record_duration("stream_processing.get_processor_status", start.elapsed());
        self.metrics.increment_counter(
            "processor_status_queries_total",
            &[
                ("processor_status", &processor_status.status.to_string()),
                ("status", "success"),
            ],
        );

        Ok(GetStreamProcessorStatusData {
            processor_info: Some(processor),
            status: Some(processor_status),
            logs: vec![], // Logs querying from database or log storage is a future enhancement
            metrics: None, // Metrics querying from metrics storage is a future enhancement
        })
    }
}
