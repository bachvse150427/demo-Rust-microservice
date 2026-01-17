//! Stream Processing Handler
//!
//! gRPC service implementation with Proto ↔ Domain conversion.

// External crates
use std::sync::Arc;
use tonic::{Request, Response, Status};

// Crate modules
use crate::application::{
    business::StreamProcessingService as BusinessService, models::stream_processing::*,
};
use crate::generated::usc::common::v1 as common_proto;
use crate::generated::usc::kafka::v1 as proto;
use crate::generated::usc::kafka::v1::stream_processing_service_server::StreamProcessingService;
use crate::infrastructure::{dt_to_ts, Error, ErrorCode};

/// Stream Processing Handler - Implements gRPC StreamProcessingService trait
#[derive(Clone)]
pub struct StreamProcessingHandler {
    service: Arc<BusinessService>,
}

impl StreamProcessingHandler {
    /// Create new stream processing handler
    pub fn new(service: Arc<BusinessService>) -> Self {
        Self { service }
    }

    /// Convert infrastructure Error to proto Error
    fn error_to_proto(e: Error) -> common_proto::Error {
        let code = match e.code() {
            ErrorCode::InvalidInput => "INVALID_INPUT",
            ErrorCode::NotFound => "NOT_FOUND",
            ErrorCode::InternalError => "INTERNAL_ERROR",
            ErrorCode::Unauthorized => "UNAUTHORIZED",
            ErrorCode::DatabaseError => "DATABASE_ERROR",
            ErrorCode::ValidationError => "VALIDATION_ERROR",
            _ => "UNKNOWN",
        };

        common_proto::Error {
            code: code.to_string(),
            message: e.to_string(),
            details: vec![],
            timestamp: Some(dt_to_ts(chrono::Utc::now())),
        }
    }
}

#[tonic::async_trait]
impl StreamProcessingService for StreamProcessingHandler {
    /// Create stream processor
    async fn create_stream_processor(
        &self,
        request: Request<proto::CreateStreamProcessorRequest>,
    ) -> Result<Response<proto::CreateStreamProcessorResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let domain_req: CreateStreamProcessorRequest = proto_req.into();

        match self.service.create_stream_processor(domain_req).await {
            Ok(data) => {
                let proto_data: proto::CreateStreamProcessorData = data.into();
                let response = proto::CreateStreamProcessorResponse {
                    correlation_id,
                    result: Some(proto::create_stream_processor_response::Result::Data(
                        proto_data,
                    )),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::CreateStreamProcessorResponse {
                    correlation_id,
                    result: Some(proto::create_stream_processor_response::Result::Error(
                        proto_error,
                    )),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// Delete stream processor
    async fn delete_stream_processor(
        &self,
        request: Request<proto::DeleteStreamProcessorRequest>,
    ) -> Result<Response<proto::DeleteStreamProcessorResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let domain_req: DeleteStreamProcessorRequest = proto_req.into();

        match self.service.delete_stream_processor(domain_req).await {
            Ok(data) => {
                let proto_data: proto::DeleteStreamProcessorData = data.into();
                let response = proto::DeleteStreamProcessorResponse {
                    correlation_id,
                    result: Some(proto::delete_stream_processor_response::Result::Data(
                        proto_data,
                    )),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::DeleteStreamProcessorResponse {
                    correlation_id,
                    result: Some(proto::delete_stream_processor_response::Result::Error(
                        proto_error,
                    )),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// List stream processors
    async fn list_stream_processors(
        &self,
        request: Request<proto::ListStreamProcessorsRequest>,
    ) -> Result<Response<proto::ListStreamProcessorsResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let domain_req: ListStreamProcessorsRequest = proto_req.into();

        match self.service.list_stream_processors(domain_req).await {
            Ok(data) => {
                let proto_data: proto::ListStreamProcessorsData = data.into();
                let response = proto::ListStreamProcessorsResponse {
                    correlation_id,
                    result: Some(proto::list_stream_processors_response::Result::Data(
                        proto_data,
                    )),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::ListStreamProcessorsResponse {
                    correlation_id,
                    result: Some(proto::list_stream_processors_response::Result::Error(
                        proto_error,
                    )),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// Get stream processor status
    async fn get_stream_processor_status(
        &self,
        request: Request<proto::GetStreamProcessorStatusRequest>,
    ) -> Result<Response<proto::GetStreamProcessorStatusResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let domain_req: GetStreamProcessorStatusRequest = proto_req.into();

        match self.service.get_stream_processor_status(domain_req).await {
            Ok(data) => {
                let proto_data: proto::GetStreamProcessorStatusData = data.into();
                let response = proto::GetStreamProcessorStatusResponse {
                    correlation_id,
                    result: Some(proto::get_stream_processor_status_response::Result::Data(
                        proto_data,
                    )),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::GetStreamProcessorStatusResponse {
                    correlation_id,
                    result: Some(proto::get_stream_processor_status_response::Result::Error(
                        proto_error,
                    )),
                };
                Ok(Response::new(response))
            }
        }
    }
}
