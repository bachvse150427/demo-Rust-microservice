use super::models::*;
use crate::generated::usc::kafka::v1 as proto;

// ============================================================================
// Proto → Domain Conversions (Direct Assignment ONLY)
// ============================================================================

impl From<proto::StreamProcessorInfo> for StreamProcessorInfo {
    fn from(proto: proto::StreamProcessorInfo) -> Self {
        Self {
            processor_id: proto.processor_id,
            processor_name: proto.processor_name,
            description: proto.description,
            input_topic: proto.input_topic,
            output_topic: proto.output_topic,
            processor_type: proto.processor_type,
            processor_config: proto.processor_config,
            owner_service: proto.owner_service,
            parameters: proto.parameters,
            parallelism: proto.parallelism,
            state_store: proto.state_store,
            dependencies: proto.dependencies,
            status: proto.status,
            created_at: proto.created_at,
            updated_at: proto.updated_at,
        }
    }
}

impl From<StreamProcessorInfo> for proto::StreamProcessorInfo {
    fn from(domain: StreamProcessorInfo) -> Self {
        Self {
            processor_id: domain.processor_id,
            processor_name: domain.processor_name,
            description: domain.description,
            input_topic: domain.input_topic,
            output_topic: domain.output_topic,
            processor_type: domain.processor_type,
            processor_config: domain.processor_config,
            owner_service: domain.owner_service,
            parameters: domain.parameters,
            parallelism: domain.parallelism,
            state_store: domain.state_store,
            dependencies: domain.dependencies,
            status: domain.status,
            created_at: domain.created_at,
            updated_at: domain.updated_at,
        }
    }
}

impl From<proto::StreamProcessorStatusInfo> for StreamProcessorStatusInfo {
    fn from(proto: proto::StreamProcessorStatusInfo) -> Self {
        Self {
            status: proto.status,
            message: proto.message,
            running_instances: proto.running_instances,
            total_instances: proto.total_instances,
            last_heartbeat: proto.last_heartbeat,
            error_message: proto.error_message,
            running_instances_list: proto.running_instances_list,
        }
    }
}

impl From<StreamProcessorStatusInfo> for proto::StreamProcessorStatusInfo {
    fn from(domain: StreamProcessorStatusInfo) -> Self {
        Self {
            status: domain.status,
            message: domain.message,
            running_instances: domain.running_instances,
            total_instances: domain.total_instances,
            last_heartbeat: domain.last_heartbeat,
            error_message: domain.error_message,
            running_instances_list: domain.running_instances_list,
        }
    }
}

impl From<proto::StreamProcessorMetrics> for StreamProcessorMetrics {
    fn from(proto: proto::StreamProcessorMetrics) -> Self {
        Self {
            messages_processed: proto.messages_processed,
            messages_failed: proto.messages_failed,
            messages_per_second: proto.messages_per_second,
            bytes_per_second: proto.bytes_per_second,
            processing_latency_ms: proto.processing_latency_ms,
            error_rate: proto.error_rate,
            state_size_bytes: proto.state_size_bytes,
            last_processed: proto.last_processed,
        }
    }
}

impl From<StreamProcessorMetrics> for proto::StreamProcessorMetrics {
    fn from(domain: StreamProcessorMetrics) -> Self {
        Self {
            messages_processed: domain.messages_processed,
            messages_failed: domain.messages_failed,
            messages_per_second: domain.messages_per_second,
            bytes_per_second: domain.bytes_per_second,
            processing_latency_ms: domain.processing_latency_ms,
            error_rate: domain.error_rate,
            state_size_bytes: domain.state_size_bytes,
            last_processed: domain.last_processed,
        }
    }
}

impl From<proto::StreamProcessorLog> for StreamProcessorLog {
    fn from(proto: proto::StreamProcessorLog) -> Self {
        Self {
            level: proto.level,
            message: proto.message,
            timestamp: proto.timestamp,
            instance_id: proto.instance_id,
            context: proto.context,
        }
    }
}

impl From<StreamProcessorLog> for proto::StreamProcessorLog {
    fn from(domain: StreamProcessorLog) -> Self {
        Self {
            level: domain.level,
            message: domain.message,
            timestamp: domain.timestamp,
            instance_id: domain.instance_id,
            context: domain.context,
        }
    }
}

// ============================================================================
// Data → Proto Conversions
// ============================================================================

impl From<CreateStreamProcessorData> for proto::CreateStreamProcessorData {
    fn from(domain: CreateStreamProcessorData) -> Self {
        Self {
            processor_id: domain.processor_id,
            created_at: domain.created_at,
            processor_info: domain.processor_info.map(Into::into),
        }
    }
}

impl From<DeleteStreamProcessorData> for proto::DeleteStreamProcessorData {
    fn from(domain: DeleteStreamProcessorData) -> Self {
        Self {
            success: domain.success,
            deleted_at: domain.deleted_at,
        }
    }
}

impl From<ListStreamProcessorsData> for proto::ListStreamProcessorsData {
    fn from(domain: ListStreamProcessorsData) -> Self {
        Self {
            processors: domain.processors.into_iter().map(Into::into).collect(),
            total_count: domain.total_count,
        }
    }
}

impl From<GetStreamProcessorStatusData> for proto::GetStreamProcessorStatusData {
    fn from(domain: GetStreamProcessorStatusData) -> Self {
        Self {
            processor_info: domain.processor_info.map(Into::into),
            status: domain.status.map(Into::into),
            metrics: domain.metrics.map(Into::into),
            logs: domain.logs.into_iter().map(Into::into).collect(),
        }
    }
}

// ============================================================================
// Request Types Conversions (Proto → Domain, Direct Assignment ONLY)
// ============================================================================

impl From<proto::CreateStreamProcessorRequest> for CreateStreamProcessorRequest {
    fn from(proto: proto::CreateStreamProcessorRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            processor_name: proto.processor_name,
            description: proto.description,
            input_topic: proto.input_topic,
            output_topic: proto.output_topic,
            processor_type: proto.processor_type,
            processor_config: proto.processor_config,
            owner_service: proto.owner_service,
            parameters: proto.parameters,
            parallelism: proto.parallelism,
            state_store: proto.state_store,
            dependencies: proto.dependencies,
            processor_id: proto.processor_id,
            user_id: proto.user_id,
        }
    }
}

impl From<proto::DeleteStreamProcessorRequest> for DeleteStreamProcessorRequest {
    fn from(proto: proto::DeleteStreamProcessorRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            processor_id: proto.processor_id,
            force: proto.force,
            reason: proto.reason,
            user_id: proto.user_id,
        }
    }
}

impl From<proto::ListStreamProcessorsRequest> for ListStreamProcessorsRequest {
    fn from(proto: proto::ListStreamProcessorsRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            pattern: proto.pattern,
            owner_service: proto.owner_service,
            status: proto.status,
            include_inactive: proto.include_inactive,
        }
    }
}

impl From<proto::GetStreamProcessorStatusRequest> for GetStreamProcessorStatusRequest {
    fn from(proto: proto::GetStreamProcessorStatusRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            processor_id: proto.processor_id,
            include_metrics: proto.include_metrics,
            include_logs: proto.include_logs,
        }
    }
}

// ============================================================================
// New Types Conversions (Added for repository usage)
// ============================================================================

impl From<proto::ProcessorParameters> for ProcessorParameters {
    fn from(proto: proto::ProcessorParameters) -> Self {
        Self {
            parameters: proto.parameters,
        }
    }
}

impl From<ProcessorParameters> for proto::ProcessorParameters {
    fn from(domain: ProcessorParameters) -> Self {
        Self {
            parameters: domain.parameters,
        }
    }
}

impl From<proto::ProcessorDependencies> for ProcessorDependencies {
    fn from(proto: proto::ProcessorDependencies) -> Self {
        Self {
            dependencies: proto.dependencies,
        }
    }
}

impl From<ProcessorDependencies> for proto::ProcessorDependencies {
    fn from(domain: ProcessorDependencies) -> Self {
        Self {
            dependencies: domain.dependencies,
        }
    }
}
